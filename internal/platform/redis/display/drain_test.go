package display

import (
	"context"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"golang.org/x/time/rate"
)

func TestFreshBoundaries(t *testing.T) {
	const limit = 1949
	const sample = 10000
	if fresh(0, 0, limit) ||
		fresh(0, sample, limit) ||
		fresh(sample+1, sample, limit) ||
		!fresh(sample, sample, limit) ||
		!fresh(sample, sample+limit-1, limit) ||
		fresh(sample, sample+limit, limit) {
		t.Fatal("freshness boundary violated")
	}
}

type countHook struct {
	cmds []string
}

func (*countHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }

func (*countHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}

func (h *countHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		h.cmds = append(h.cmds, cmd.Name())
		return next(ctx, cmd)
	}
}

func TestDrainSuppressesOptionalCacheWork(t *testing.T) {
	client := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	defer client.Close()
	hook := &countHook{}
	client.AddHook(hook)
	cache, err := New(client, Policy{
		Operation:    "drain test",
		MaxAge:       time.Second,
		ClockError:   25 * time.Millisecond,
		TrustedClock: true,
		MaxBytes:     512,
		GetBudget:    50 * time.Millisecond,
		SourceBudget: 50 * time.Millisecond,
		UpdateBudget: 30 * time.Millisecond,
		MaxInFlight:  2,
		SourceRate:   rate.Limit(100),
		SourceBurst:  2,
	}, Codec[string]{
		Format:   1,
		Validate: func(_ string, v string) bool { return v != "" },
	})
	if err != nil {
		t.Fatal(err)
	}
	cache.draining = func() bool { return true }
	got, found, err := cache.Get(t.Context(), "k", Public, func(context.Context) (string, bool, error) {
		return "ok", true, nil
	})
	if err != nil || !found || got != "ok" {
		t.Fatalf("unexpected drained read: got=%q found=%t err=%v", got, found, err)
	}
	cache.Invalidate(t.Context(), "k")
	if len(hook.cmds) != 0 {
		t.Fatalf("drain allowed optional cache commands: %v", hook.cmds)
	}
}
