//go:build integration

package handler_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/messaging/orders/integration/buyer"
	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/internal/platform/runtime/safelog/safelogtest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestOrdersConnectionOwnership(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../..", "orders", "app,worker")
	catalog, target := serveCatalog(t)

	singleCfg := cluster.Config("orders_app")
	singleCfg.MaxConns = 1
	service, replica := mountWithConfig(t, singleCfg, target, buyer.Access(""))

	t.Run("releases_connection_before_catalog_and_replays_offline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		k1 := `"` + uuid.New().String() + `"`
		first := post(ctx, replica, body, k1)
		if first.Code != http.StatusCreated {
			t.Fatalf("seed draft returned %d %s", first.Code, first.Body.String())
		}
		var seedDraft repository.Response
		check(t, json.Unmarshal(first.Body.Bytes(), &seedDraft))

		entered := make(chan struct{})
		hold, release := context.WithCancel(ctx)
		reqCtx, cancelReq := context.WithCancel(ctx)
		var wg sync.WaitGroup
		defer func() {
			cancelReq()
			release()
			wg.Wait()
			select {
			case <-catalog.next:
			default:
			}
		}()
		catalog.next <- func(rpcCtx context.Context) error {
			close(entered)
			select {
			case <-hold.Done():
				return nil
			case <-rpcCtx.Done():
				return rpcCtx.Err()
			}
		}

		k2 := `"` + uuid.New().String() + `"`
		resCh := make(chan *httptest.ResponseRecorder, 1)
		wg.Go(func() { resCh <- post(reqCtx, replica, body, k2) })
		select {
		case <-entered:
		case early := <-resCh:
			t.Fatalf("Create finished before the Catalog hook ran: %d %s", early.Code, early.Body.String())
		case <-ctx.Done():
			t.Fatalf("waiting for Catalog: %v", ctx.Err())
		}

		if got := service.Drafts.Store.Pool.Stat().AcquiredConns(); got != 0 {
			t.Fatalf("Create held %d pool connections during Catalog RPC", got)
		}
		concurrentCancel := cancelDraft(ctx, replica, seedDraft.DraftID, 1, `"`+uuid.New().String()+`"`)
		if concurrentCancel.Code != http.StatusOK {
			t.Fatalf("concurrent cancel during Catalog RPC returned %d %s", concurrentCancel.Code, concurrentCancel.Body.String())
		}
		release()
		second := <-resCh
		if second.Code != http.StatusCreated {
			t.Fatalf("Create after RPC returned %d %s", second.Code, second.Body.String())
		}

		beforeCalls := catalog.calls.Load()
		catalog.next <- func(context.Context) error { return status.Error(codes.Unavailable, "offline") }
		replay := post(ctx, replica, body, k2)
		if replay.Code != http.StatusCreated || !bytes.Equal(replay.Body.Bytes(), second.Body.Bytes()) {
			t.Fatalf("offline replay returned %d %s", replay.Code, replay.Body.String())
		}
		if catalog.calls.Load() != beforeCalls {
			t.Fatalf("offline replay reached Catalog: before=%d after=%d", beforeCalls, catalog.calls.Load())
		}
		select {
		case <-catalog.next:
		default:
			t.Fatal("queued Catalog fault was unexpectedly consumed")
		}
	})

	t.Run("busy_pool_create_returns_503_and_cancel_observes_slow_acquire", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		seed := post(ctx, replica, body, `"`+uuid.New().String()+`"`)
		if seed.Code != http.StatusCreated {
			t.Fatalf("seed draft returned %d %s", seed.Code, seed.Body.String())
		}
		var draft repository.Response
		check(t, json.Unmarshal(seed.Body.Bytes(), &draft))

		held, err := service.Drafts.Store.Pool.Acquire(ctx)
		check(t, err)
		releaseHeld := sync.OnceFunc(held.Release)
		defer releaseHeld()
		start := time.Now()
		busyCreate := post(ctx, replica, body, `"`+uuid.New().String()+`"`)
		elapsed := time.Since(start)
		releaseHeld()
		if busyCreate.Code != http.StatusServiceUnavailable || elapsed >= 500*time.Millisecond {
			t.Fatalf("busy pool Create = %d in %v body=%s, want 503 under 500ms", busyCreate.Code, elapsed, busyCreate.Body.String())
		}
		if got := service.Drafts.Store.Pool.Stat().AcquiredConns(); got != 0 {
			t.Fatalf("busy pool Create leaked %d connections", got)
		}

		logs := safelogtest.Capture(t)
		before := logs.String()
		heldSlow, err := service.Drafts.Store.Pool.Acquire(ctx)
		check(t, err)
		releaseSlow := sync.OnceFunc(heldSlow.Release)
		var timerWG sync.WaitGroup
		timerWG.Add(1)
		timer := time.AfterFunc(20*time.Millisecond, func() {
			defer timerWG.Done()
			releaseSlow()
		})
		defer func() {
			if timer.Stop() {
				timerWG.Done()
			}
			releaseSlow()
			timerWG.Wait()
		}()
		cancelResp := cancelDraft(ctx, replica, draft.DraftID, 1, `"`+uuid.New().String()+`"`)
		if cancelResp.Code != http.StatusOK {
			t.Fatalf("slow-acquire Cancel = %d %s, want 200", cancelResp.Code, cancelResp.Body.String())
		}
		delta := strings.TrimPrefix(logs.String(), before)
		sawSlowAcquire := false
		for line := range strings.Lines(delta) {
			var ev struct {
				Content string `json:"content"`
				Phase   string `json:"phase"`
				Outcome string `json:"outcome"`
			}
			if json.Unmarshal([]byte(line), &ev) == nil && ev.Content == "orders cancel postgres" && ev.Phase == "acquire" && ev.Outcome == "ok" {
				sawSlowAcquire = true
				break
			}
		}
		if !sawSlowAcquire {
			t.Fatalf("Orders Cancel missed slow acquire diagnostic:\n%s", delta)
		}
	})
}
