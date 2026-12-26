//go:build integration

package notes

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/redis"
	local "example.com/backend/internal/platform/runtime"
)

func TestCloseClients(t *testing.T) {
	var c Config
	if err := local.Load("/config/service.yaml", &c); err != nil {
		t.Fatal("missing service settings")
	}
	invalid := c
	cacheConfig := *c.Cache
	cacheConfig.User = "Invalid Role"
	invalid.Cache = &cacheConfig
	if partial, err := NewServiceContext(invalid, 1, 7, func() bool { return true }); !errors.Is(err, redis.ErrConfig) || partial != nil {
		t.Fatal("expected cache setup to reject an invalid cache role")
	}
	s, err := NewServiceContext(c, 1, 7, func() bool { return true })
	if err != nil {
		t.Fatal("client setup failed")
	}
	closeDone := make(chan struct{})
	var closeErr error
	startClose := sync.OnceFunc(func() {
		go func() {
			closeErr = s.Close(t.Context())
			close(closeDone)
		}()
	})
	waitClose := sync.OnceValue(func() error {
		startClose()
		<-closeDone
		return closeErr
	})
	t.Cleanup(func() {
		_ = waitClose()
	})
	pool, cache := s.Notes.DB, s.cache
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	var sessions int
	if pool.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename='notes_app'").Scan(&sessions) != nil || sessions != 1 {
		t.Fatal("cache setup failure left an open application connection")
	}
	const key = "local:notes:display:closing"
	if err := cache.Get(ctx, key).Err(); !errors.Is(err, goredis.Nil) {
		t.Fatal("expected an authenticated miss before close")
	}
	lease, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal("expected an active lease")
	}
	releaseLease := sync.OnceFunc(lease.Release)
	defer releaseLease()
	next, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal("expected spare pool capacity")
	}
	next.Release()
	startClose()
	pending := errors.New("pool still admitting")
	_, err = backoff.Retry(ctx, func() (struct{}, error) {
		select {
		case <-closeDone:
			t.Fatalf("close returned while the database lease was active (success=%t)", closeErr == nil)
		default:
		}
		if next, acquireErr := pool.Acquire(ctx); acquireErr == nil {
			next.Release()
			return struct{}{}, pending
		}
		return struct{}{}, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil || ctx.Err() != nil {
		t.Fatal("database pool did not close admission")
	}
	if err := cache.Get(ctx, key).Err(); !errors.Is(err, goredis.ErrClosed) {
		t.Fatal("cache client still usable after pool admission closed")
	}
	var alive bool
	if lease.QueryRow(ctx, "SELECT current_user='notes_app'").Scan(&alive) != nil || !alive {
		t.Fatal("client shutdown interrupted an active lease")
	}
	select {
	case <-closeDone:
		t.Fatalf("close returned before release (success=%t)", closeErr == nil)
	default:
	}
	releaseLease()
	select {
	case <-closeDone:
		if closeErr != nil || pool.Stat().TotalConns() != 0 {
			t.Fatal("service failed to release clients")
		}
	case <-ctx.Done():
		t.Fatal("close did not finish after release")
	}
	next, err = pool.Acquire(ctx)
	if err == nil {
		next.Release()
		t.Fatal("closed pool accepted another user")
	}
	if ctx.Err() != nil {
		t.Fatal("pool rejection depended on expiration")
	}
}
