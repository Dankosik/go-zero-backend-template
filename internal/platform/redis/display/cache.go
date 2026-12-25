package display

import (
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"regexp"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"golang.org/x/time/rate"

	local "example.com/backend/internal/platform/runtime"
)

const (
	minPayloadBytes = 64
	maxPayloadBytes = 1 << 20
	respCRLFScratch = 2
)

var safeOperationPattern = regexp.MustCompile(`^[a-zA-Z0-9 _-]{1,80}$`)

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
	Draining     func() bool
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
	slots        chan struct{}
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
	if !validPolicy(client, policy, codec) {
		return nil, ErrConfig
	}
	horizon := policy.MaxAge - 2*policy.ClockError - time.Millisecond
	limitMS := horizon.Milliseconds()
	if limitMS < 1 {
		return nil, ErrConfig
	}
	draining := policy.Draining
	if draining == nil {
		draining = func() bool { return false }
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
		slots:        make(chan struct{}, policy.MaxInFlight),
		starts:       rate.NewLimiter(policy.SourceRate, policy.SourceBurst),
		format:       codec.Format,
		validate:     codec.Validate,
		draining:     draining,
	}, nil
}

func validPolicy[T any](client *goredis.Client, policy Policy, codec Codec[T]) bool {
	if !safeOperation(policy.Operation) || codec.Format < 1 || codec.Validate == nil {
		return false
	}
	if policy.MaxAge <= 0 || policy.ClockError < 0 || policy.ClockError > policy.MaxAge/2 {
		return false
	}
	if client == nil && policy.TrustedClock {
		return false
	}
	if policy.MaxBytes < minPayloadBytes || policy.MaxBytes > maxPayloadBytes {
		return false
	}
	if policy.GetBudget <= 0 || policy.SourceBudget <= 0 || policy.UpdateBudget <= 0 ||
		policy.SourceBudget > math.MaxInt64-local.CallerReserve ||
		policy.GetBudget > math.MaxInt64-local.CallerReserve-policy.SourceBudget ||
		policy.UpdateBudget > math.MaxInt64-local.CallerReserve {
		return false
	}
	return policy.MaxInFlight >= 1 && policy.SourceBurst >= 1 &&
		policy.SourceRate > 0 && policy.SourceRate < rate.Inf
}

func (c *Cache[T]) Limit() time.Duration {
	if c == nil || !c.initialized {
		return 0
	}
	return time.Duration(c.limitMS) * time.Millisecond
}

type cacheLookup[T any] struct {
	entry *envelope[T]
	fill  bool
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
	if err := checkAccess(ctx, authorize); err != nil {
		return zero, false, err
	}
	if !c.tryAcquireSlot() {
		c.event(ctx, start, "display_capacity")
		return zero, false, ErrUnavailable
	}
	defer c.releaseSlot()

	attempt, err := c.tryCache(ctx, start, key, authorize)
	if err != nil || attempt.hit {
		return attempt.value, attempt.hit, err
	}
	return c.loadFromSource(ctx, start, key, attempt.fill, authorize, load)
}

func checkAccess(ctx context.Context, authorize func(context.Context) error) error {
	if err := authorize(ctx); err != nil {
		return err
	}
	return ctx.Err()
}

type cacheAttempt[T any] struct {
	value T
	hit   bool
	fill  bool
}

func (c *Cache[T]) tryCache(
	ctx context.Context,
	start time.Time,
	key string,
	authorize func(context.Context) error,
) (cacheAttempt[T], error) {
	if c.client == nil || !c.trustedClock || !c.cacheAllowed(ctx, c.getBudget+c.sourceBudget) {
		c.event(ctx, start, "cache_bypass")
		return cacheAttempt[T]{}, nil
	}
	res := c.lookup(ctx, key)
	if res.entry == nil {
		return cacheAttempt[T]{fill: res.fill}, nil
	}
	if err := checkAccess(ctx, authorize); err != nil {
		return cacheAttempt[T]{}, err
	}
	if fresh(res.entry.SampledBeforeMS, time.Now().UnixMilli(), c.limitMS) {
		c.event(ctx, start, "cache_hit")
		return cacheAttempt[T]{value: res.entry.Value, hit: true}, nil
	}
	c.event(ctx, start, "cache_stale")
	return cacheAttempt[T]{fill: true}, nil
}

func (c *Cache[T]) loadFromSource(
	ctx context.Context,
	start time.Time,
	key string,
	fill bool,
	authorize func(context.Context) error,
	load func(context.Context) (T, bool, error),
) (T, bool, error) {
	var zero T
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
	if err := checkAccess(ctx, authorize); err != nil {
		return zero, false, err
	}
	if fill && found && c.store(ctx, key, value, sample) {
		if err := ctx.Err(); err != nil {
			return zero, false, err
		}
		if err := checkAccess(ctx, authorize); err != nil {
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
	if !c.cacheAllowed(ctx, c.updateBudget) || !c.tryAcquireSlot() {
		c.event(ctx, start, "cache_del_skipped")
		return
	}
	defer c.releaseSlot()
	del, cancel := context.WithTimeout(ctx, c.updateBudget)
	defer cancel()
	if c.client.Del(del, key).Err() != nil || del.Err() != nil {
		c.event(ctx, start, "cache_del_failed")
		return
	}
	c.event(ctx, start, "cache_del")
}

func (c *Cache[T]) lookup(ctx context.Context, key string) cacheLookup[T] {
	start := time.Now()
	get, cancel := context.WithTimeout(ctx, c.getBudget)
	defer cancel()
	buf := make([]byte, c.maxBytes+respCRLFScratch)
	n, err := c.client.GetToBuffer(get, key, buf).Result()
	end, _ := get.Deadline()
	netErr, network := errors.AsType[net.Error](err)
	switch {
	case time.Until(end) <= 0 || network && netErr.Timeout() ||
		errors.Is(err, goredis.ErrPoolTimeout) || errors.Is(err, context.DeadlineExceeded):
		c.event(ctx, start, "cache_timeout")
		return cacheLookup[T]{}
	case get.Err() != nil:
		c.event(ctx, start, "cache_error")
		return cacheLookup[T]{}
	case errors.Is(err, goredis.Nil):
		c.event(ctx, start, "cache_miss")
		return cacheLookup[T]{fill: true}
	case err != nil && isBufferTooSmall(err):
		c.event(ctx, start, "cache_invalid")
		return cacheLookup[T]{fill: true}
	case err != nil:
		outcome := "cache_error"
		if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
			outcome = "cache_tls"
		} else if goredis.IsAuthError(err) || goredis.IsPermissionError(err) {
			outcome = "cache_auth"
		}
		c.event(ctx, start, outcome)
		return cacheLookup[T]{}
	case n == 0:
		c.event(ctx, start, "cache_empty")
		return cacheLookup[T]{fill: true}
	case n > c.maxBytes:
		c.event(ctx, start, "cache_invalid")
		return cacheLookup[T]{fill: true}
	}
	var env envelope[T]
	if json.Unmarshal(buf[:n], &env, json.RejectUnknownMembers(true)) != nil ||
		env.Format != c.format || env.Key != key || env.SampledBeforeMS <= 0 || !c.validate(key, env.Value) {
		c.event(ctx, start, "cache_invalid")
		return cacheLookup[T]{fill: true}
	}
	if !fresh(env.SampledBeforeMS, time.Now().UnixMilli(), c.limitMS) {
		c.event(ctx, start, "cache_stale")
		return cacheLookup[T]{fill: true}
	}
	return cacheLookup[T]{entry: &env}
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
	slog.InfoContext(ctx, c.operation,
		slog.String("outcome", outcome),
		slog.Duration("duration", time.Since(start)),
	)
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

func (c *Cache[T]) tryAcquireSlot() bool {
	select {
	case c.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

func (c *Cache[T]) releaseSlot() {
	<-c.slots
}

func isBufferTooSmall(err error) bool {
	return strings.HasPrefix(err.Error(), "redis: buffer too small:")
}

func safeOperation(s string) bool {
	return safeOperationPattern.MatchString(s)
}
