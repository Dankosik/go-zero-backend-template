package display

import (
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"math"
	"math/rand/v2"
	"net"
	"strings"
	"time"

	local "example.com/backend/internal/platform/runtime"

	goredis "github.com/redis/go-redis/v9"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/core/syncx"
	"golang.org/x/time/rate"
)

const (
	minPayloadBytes = 64
	maxPayloadBytes = 1 << 20
)

var (
	ErrConfig      = errors.New("display_config")
	ErrUnavailable = errors.New("display_unavailable")
)

type Policy struct {
	Operation    string
	MaxAge       time.Duration
	ClockError   time.Duration
	TrustedClock bool
	MaxBytes     int
	GetBudget    time.Duration
	SourceBudget time.Duration
	UpdateBudget time.Duration
	MaxInFlight  int
	SourceRate   rate.Limit
	SourceBurst  int
}

type Codec[T any] struct {
	Format   int
	Validate func(key string, value T) bool
}

type Cache[T any] struct {
	initialized  bool
	client       *goredis.Client
	operation    string
	maxAge       time.Duration
	limitMS      int64
	trustedClock bool
	maxBytes     int
	getBudget    time.Duration
	sourceBudget time.Duration
	updateBudget time.Duration
	slots        syncx.Limit
	starts       *rate.Limiter
	format       int
	validate     func(key string, value T) bool
	draining     func() bool
}

type envelope[T any] struct {
	Format          int    `json:"format"`
	Key             string `json:"key"`
	SampledBeforeMS int64  `json:"sampled_before_ms"`
	Value           T      `json:"value"`
}

func Public(context.Context) error {
	return nil
}

func New[T any](client *goredis.Client, policy Policy, codec Codec[T]) (*Cache[T], error) {
	if !safeOperation(policy.Operation) ||
		policy.MaxAge <= 0 || policy.ClockError < 0 || policy.ClockError > policy.MaxAge/2 ||
		client == nil && policy.TrustedClock ||
		policy.MaxBytes < minPayloadBytes || policy.MaxBytes > maxPayloadBytes ||
		policy.GetBudget <= 0 || policy.SourceBudget <= 0 || policy.UpdateBudget <= 0 ||
		policy.SourceBudget > math.MaxInt64-local.CallerReserve ||
		policy.GetBudget > math.MaxInt64-local.CallerReserve-policy.SourceBudget ||
		policy.UpdateBudget > math.MaxInt64-local.CallerReserve ||
		policy.MaxInFlight < 1 ||
		policy.SourceRate <= 0 || policy.SourceRate >= rate.Inf || math.IsNaN(float64(policy.SourceRate)) || math.IsInf(float64(policy.SourceRate), 0) ||
		policy.SourceBurst < 1 ||
		codec.Format < 1 || codec.Validate == nil {
		return nil, ErrConfig
	}
	horizon := policy.MaxAge - 2*policy.ClockError - time.Millisecond
	limitMS := int64(horizon / time.Millisecond)
	if horizon <= 0 || limitMS < 1 {
		return nil, ErrConfig
	}
	return &Cache[T]{
		initialized:  true,
		client:       client,
		operation:    policy.Operation,
		maxAge:       policy.MaxAge,
		limitMS:      limitMS,
		trustedClock: policy.TrustedClock,
		maxBytes:     policy.MaxBytes,
		getBudget:    policy.GetBudget,
		sourceBudget: policy.SourceBudget,
		updateBudget: policy.UpdateBudget,
		slots:        syncx.NewLimit(policy.MaxInFlight),
		starts:       rate.NewLimiter(policy.SourceRate, policy.SourceBurst),
		format:       codec.Format,
		validate:     codec.Validate,
		draining:     processDraining,
	}, nil
}

func (c *Cache[T]) Limit() time.Duration {
	if c == nil || !c.initialized {
		return 0
	}
	return time.Duration(c.limitMS) * time.Millisecond
}

func (c *Cache[T]) Get(
	ctx context.Context,
	key string,
	authorize func(context.Context) error,
	load func(context.Context) (T, bool, error),
) (T, bool, error) {
	var zero T
	if c == nil || !c.initialized || key == "" || authorize == nil || load == nil {
		return zero, false, ErrConfig
	}
	start := time.Now()
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	if err := authorize(ctx); err != nil {
		return zero, false, err
	}
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	if !c.slots.TryBorrow() {
		c.event(ctx, start, "display_capacity")
		return zero, false, ErrUnavailable
	}
	defer func() { _ = c.slots.Return() }()

	var fill bool
	if c.client != nil && c.trustedClock && c.cacheAllowed(ctx, c.getBudget+c.sourceBudget) {
		var entry *envelope[T]
		entry, fill = c.lookup(ctx, key)
		if entry != nil {
			if err := authorize(ctx); err != nil {
				return zero, false, err
			}
			if err := ctx.Err(); err != nil {
				return zero, false, err
			}
			if fresh(entry.SampledBeforeMS, time.Now().UnixMilli(), c.limitMS) {
				return entry.Value, true, nil
			}
			c.event(ctx, start, "cache_stale")
			fill = true
		}
	} else {
		c.event(ctx, start, "cache_bypass")
	}

	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	if !hasBudget(ctx, c.sourceBudget) || !c.starts.Allow() {
		c.event(ctx, start, "source_rejected")
		return zero, false, ErrUnavailable
	}
	c.event(ctx, start, "source_start")
	sample := time.Now()
	value, found, err := load(ctx)
	if err != nil {
		return zero, false, err
	}
	if err := authorize(ctx); err != nil {
		return zero, false, err
	}
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	if fill && found && c.store(ctx, key, value, sample) {
		if err := ctx.Err(); err != nil {
			return zero, false, err
		}
		if err := authorize(ctx); err != nil {
			return zero, false, err
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	now := time.Now()
	if now.Sub(sample) >= c.maxAge || c.trustedClock && !fresh(sample.UnixMilli(), now.UnixMilli(), c.limitMS) {
		c.event(ctx, sample, "source_stale")
		return zero, false, ErrUnavailable
	}
	if !found {
		return zero, false, nil
	}
	return value, true, nil
}

func (c *Cache[T]) Invalidate(ctx context.Context, key string) {
	if c == nil || !c.initialized || c.client == nil || key == "" {
		return
	}
	start := time.Now()
	if !c.cacheAllowed(ctx, c.updateBudget) || !c.slots.TryBorrow() {
		c.event(ctx, start, "cache_del_skipped")
		return
	}
	defer func() { _ = c.slots.Return() }()
	del, cancel := context.WithTimeout(ctx, c.updateBudget)
	defer cancel()
	if c.client.Del(del, key).Err() != nil || del.Err() != nil {
		c.event(ctx, start, "cache_del_failed")
		return
	}
	c.event(ctx, start, "cache_del")
}

func (c *Cache[T]) lookup(ctx context.Context, key string) (*envelope[T], bool) {
	start := time.Now()
	get, cancel := context.WithTimeout(ctx, c.getBudget)
	defer cancel()
	buf := make([]byte, c.maxBytes+2)
	n, err := c.client.GetToBuffer(get, key, buf).Result()
	end, _ := get.Deadline()
	netErr, network := errors.AsType[net.Error](err)
	switch {
	case time.Until(end) <= 0 || network && netErr.Timeout() ||
		errors.Is(err, goredis.ErrPoolTimeout) || errors.Is(err, context.DeadlineExceeded):
		c.event(ctx, start, "cache_timeout")
		return nil, false
	case get.Err() != nil:
		c.event(ctx, start, "cache_error")
		return nil, false
	case errors.Is(err, goredis.Nil):
		c.event(ctx, start, "cache_miss")
		return nil, true
	case err != nil && isBufferTooSmall(err):
		c.event(ctx, start, "cache_invalid")
		return nil, true
	case err != nil:
		outcome := "cache_error"
		if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
			outcome = "cache_tls"
		} else if goredis.HasErrorPrefix(err, "WRONGPASS") || goredis.HasErrorPrefix(err, "NOAUTH") || goredis.HasErrorPrefix(err, "NOPERM") {
			outcome = "cache_auth"
		}
		c.event(ctx, start, outcome)
		return nil, false
	case n == 0:
		c.event(ctx, start, "cache_empty")
		return nil, true
	case n > c.maxBytes:
		c.event(ctx, start, "cache_invalid")
		return nil, true
	}
	var env envelope[T]
	if json.Unmarshal(buf[:n], &env, json.RejectUnknownMembers(true)) != nil ||
		env.Format != c.format || env.Key != key || env.SampledBeforeMS <= 0 || !c.validate(key, env.Value) {
		c.event(ctx, start, "cache_invalid")
		return nil, true
	}
	if !fresh(env.SampledBeforeMS, time.Now().UnixMilli(), c.limitMS) {
		c.event(ctx, start, "cache_stale")
		return nil, true
	}
	c.event(ctx, start, "cache_hit")
	return &env, false
}

func (c *Cache[T]) store(ctx context.Context, key string, value T, sample time.Time) bool {
	start := time.Now()
	if !c.cacheAllowed(ctx, c.updateBudget) || !c.validate(key, value) {
		c.event(ctx, start, "cache_set_skipped")
		return false
	}
	sampleMS := sample.UnixMilli()
	env := envelope[T]{
		Format:          c.format,
		Key:             key,
		SampledBeforeMS: sampleMS,
		Value:           value,
	}
	data, err := json.Marshal(env)
	now := time.Now()
	nowMS := now.UnixMilli()
	if err != nil || len(data) > c.maxBytes || now.Sub(sample) >= c.maxAge || !fresh(sampleMS, nowMS, c.limitMS) {
		c.event(ctx, start, "cache_set_skipped")
		return false
	}
	jitter := int64(0)
	if bound := 1 + c.limitMS/10; bound > 1 {
		jitter = rand.Int64N(bound) //nolint:gosec // G404: non-security cache TTL jitter
	}
	ms := c.limitMS - (nowMS - sampleMS) - jitter
	if ms <= 0 || !c.cacheAllowed(ctx, c.updateBudget) {
		c.event(ctx, start, "cache_set_skipped")
		return false
	}
	set, cancel := context.WithTimeout(ctx, c.updateBudget)
	defer cancel()
	if c.client.Set(set, key, data, time.Duration(ms)*time.Millisecond).Err() != nil || set.Err() != nil {
		c.event(ctx, start, "cache_set_failed")
		return true
	}
	c.event(ctx, start, "cache_set")
	return true
}

func (c *Cache[T]) cacheAllowed(ctx context.Context, cost time.Duration) bool {
	if c.draining() {
		return false
	}
	return ctx.Err() == nil && hasBudget(ctx, cost)
}

func (c *Cache[T]) event(ctx context.Context, start time.Time, outcome string) {
	logx.WithContext(ctx).WithDuration(time.Since(start)).Infow(c.operation, logx.Field("outcome", outcome))
}

func fresh(sampleMS, nowMS, limitMS int64) bool {
	return sampleMS > 0 && sampleMS <= nowMS && nowMS-sampleMS < limitMS
}

func hasBudget(ctx context.Context, cost time.Duration) bool {
	end, ok := ctx.Deadline()
	if !ok {
		return true
	}
	remaining := time.Until(end)
	return remaining >= local.CallerReserve && remaining-local.CallerReserve >= cost
}

func processDraining() bool {
	select {
	case <-proc.Done():
		return true
	default:
		return false
	}
}

func isBufferTooSmall(err error) bool {
	return strings.HasPrefix(err.Error(), "redis: buffer too small:")
}

func safeOperation(s string) bool {
	if len(s) == 0 || len(s) > 80 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != ' ' && c != '_' && c != '-' {
			return false
		}
	}
	return true
}
