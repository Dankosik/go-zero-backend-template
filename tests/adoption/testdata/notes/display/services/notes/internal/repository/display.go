package repository

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"strings"
	"time"

	"example.org/library/internal/platform/local"

	"github.com/redis/go-redis/v9"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/core/syncx"
	"golang.org/x/time/rate"
)

const (
	displayAge     = 2 * time.Second
	clockError     = 25 * time.Millisecond
	displayLimitMS = int64((displayAge - 2*clockError - time.Millisecond) / time.Millisecond)
	displayBytes   = 4096
	getBudget      = 120 * time.Millisecond
	sourceBudget   = 150 * time.Millisecond
	updateBudget   = 30 * time.Millisecond
)

type Preview struct {
	notes        Notes
	cache        *redis.Client
	trustedClock bool
	slots        syncx.Limit
	starts       *rate.Limiter
}

var ErrPermission = errors.New("display permission denied")

func NewPreview(notes Notes, cache *redis.Client, trustedClock bool) *Preview {
	return &Preview{
		notes: notes, cache: cache, trustedClock: trustedClock,
		slots: syncx.NewLimit(2), starts: rate.NewLimiter(20, 2),
	}
}

type displayEntry struct {
	Format          int    `json:"format"`
	SpaceID         int64  `json:"space_id"`
	ID              int64  `json:"id"`
	Visibility      string `json:"visibility"`
	Locale          string `json:"locale"`
	Title           string `json:"title"`
	Revision        int64  `json:"revision"`
	SampledBeforeMS int64  `json:"sampled_before_ms"`
}

func displayKey(space, id int64) string {
	return fmt.Sprintf("local:notes:display:v1:%d:public:ru:%d", space, id)
}

func (v displayEntry) valid(space, id int64) bool {
	return v.Format == 1 && v.SpaceID > 0 && v.SpaceID == space && v.ID > 0 && v.ID == id &&
		v.Visibility == "public" && v.Locale == "ru" && v.Revision > 0 &&
		len(v.Title) > 0 && len(v.Title) <= 512 && !strings.ContainsRune(v.Title, 0) &&
		v.SampledBeforeMS > 0
}

func fresh(sample, now int64) bool {
	return sample > 0 && sample <= now && now-sample < displayLimitMS
}

func hasBudget(ctx context.Context, cost time.Duration) bool {
	end, ok := ctx.Deadline()
	return !ok || time.Until(end) >= cost+local.CallerReserve
}

func cacheAllowed(ctx context.Context, cost time.Duration) bool {
	select {
	case <-proc.Done():
		return false
	default:
		return ctx.Err() == nil && hasBudget(ctx, cost)
	}
}

func displayEvent(ctx context.Context, start time.Time, outcome string) {
	logx.WithContext(ctx).WithDuration(time.Since(start)).Infow("notes display", logx.Field("outcome", outcome))
}

func (p *Preview) Show(ctx context.Context, id int64, allowed func() bool) (Note, error) {
	start := time.Now()
	if err := ctx.Err(); err != nil {
		return Note{}, err
	}
	if !p.slots.TryBorrow() {
		displayEvent(ctx, start, "display_capacity")
		return Note{}, ErrUnavailable
	}
	defer func() { _ = p.slots.Return() }()

	key := displayKey(p.notes.SpaceID, id)
	var fill bool
	if p.cache != nil && p.trustedClock && cacheAllowed(ctx, getBudget+sourceBudget) {
		var entry *displayEntry
		entry, fill = p.lookup(ctx, key, id)
		if entry != nil {
			if !allowed() {
				return Note{}, ErrPermission
			}
			if err := ctx.Err(); err != nil {
				return Note{}, err
			}
			if fresh(entry.SampledBeforeMS, time.Now().UnixMilli()) {
				return Note{Title: entry.Title, Revision: entry.Revision}, nil
			}
			displayEvent(ctx, start, "cache_stale")
			fill = true
		}
	} else {
		displayEvent(ctx, start, "cache_bypass")
	}

	if err := ctx.Err(); err != nil {
		return Note{}, err
	}
	if !hasBudget(ctx, sourceBudget) || !p.starts.Allow() {
		displayEvent(ctx, start, "source_rejected")
		return Note{}, ErrUnavailable
	}
	displayEvent(ctx, start, "source_start")
	sample := time.Now()
	note, err := p.notes.Get(ctx, id)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return Note{}, err
	}
	if fill && err == nil {
		p.store(ctx, key, id, note, sample.UnixMilli())
	}
	if !allowed() {
		return Note{}, ErrPermission
	}
	if ctx.Err() != nil {
		return Note{}, ctx.Err()
	}
	now := time.Now()
	if now.Sub(sample) >= displayAge || p.trustedClock && !fresh(sample.UnixMilli(), now.UnixMilli()) {
		displayEvent(ctx, sample, "source_stale")
		return Note{}, ErrUnavailable
	}
	return note, err
}

func (p *Preview) lookup(ctx context.Context, key string, id int64) (hit *displayEntry, fill bool) {
	start := time.Now()
	get, cancel := context.WithTimeout(ctx, getBudget)
	defer cancel()
	buf := make([]byte, displayBytes)
	n, err := p.cache.GetToBuffer(get, key, buf).Result()
	end, _ := get.Deadline()
	netErr, network := errors.AsType[net.Error](err)
	switch {
	case time.Until(end) <= 0 || network && netErr.Timeout():
		displayEvent(ctx, start, "cache_timeout")
		return nil, false
	case get.Err() != nil:
		displayEvent(ctx, start, "cache_error")
		return nil, false
	case errors.Is(err, redis.Nil):
		displayEvent(ctx, start, "cache_miss")
		return nil, true
	case err != nil:
		displayEvent(ctx, start, "cache_error")
		return nil, false
	case n == 0:
		displayEvent(ctx, start, "cache_empty")
		return nil, true
	}
	var entry displayEntry
	if json.Unmarshal(buf[:n], &entry, json.RejectUnknownMembers(true)) != nil || !entry.valid(p.notes.SpaceID, id) {
		displayEvent(ctx, start, "cache_invalid")
		return nil, true
	}
	if !fresh(entry.SampledBeforeMS, time.Now().UnixMilli()) {
		displayEvent(ctx, start, "cache_stale")
		return nil, true
	}
	displayEvent(ctx, start, "cache_hit")
	return &entry, false
}

func (p *Preview) store(ctx context.Context, key string, id int64, note Note, sample int64) {
	start := time.Now()
	entry := displayEntry{
		Format: 1, SpaceID: p.notes.SpaceID, ID: id, Visibility: "public", Locale: "ru",
		Title: note.Title, Revision: note.Revision, SampledBeforeMS: sample,
	}
	if !cacheAllowed(ctx, updateBudget) || !entry.valid(p.notes.SpaceID, id) {
		displayEvent(ctx, start, "cache_set_skipped")
		return
	}
	data, err := json.Marshal(entry)
	now := time.Now().UnixMilli()
	if err != nil || len(data) > displayBytes || !fresh(sample, now) {
		displayEvent(ctx, start, "cache_set_skipped")
		return
	}
	ms := displayLimitMS - (now - sample) - rand.Int64N(1+displayLimitMS/10)
	if ms <= 0 || !cacheAllowed(ctx, updateBudget) {
		displayEvent(ctx, start, "cache_set_skipped")
		return
	}
	set, cancel := context.WithTimeout(ctx, updateBudget)
	defer cancel()
	if p.cache.Set(set, key, data, time.Duration(ms)*time.Millisecond).Err() != nil || set.Err() != nil {
		displayEvent(ctx, start, "cache_set_failed")
		return
	}
	displayEvent(ctx, start, "cache_set")
}

func (p *Preview) Invalidate(ctx context.Context, id int64, result EditResult) {
	if !result.Changed || p.cache == nil {
		return
	}
	start := time.Now()
	if !cacheAllowed(ctx, updateBudget) || !p.slots.TryBorrow() {
		displayEvent(ctx, start, "cache_del_skipped")
		return
	}
	defer func() { _ = p.slots.Return() }()
	del, cancel := context.WithTimeout(ctx, updateBudget)
	defer cancel()
	if p.cache.Del(del, displayKey(p.notes.SpaceID, id)).Err() != nil || del.Err() != nil {
		displayEvent(ctx, start, "cache_del_failed")
		return
	}
	displayEvent(ctx, start, "cache_del")
}
