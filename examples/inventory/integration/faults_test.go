//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/inventory/internal/handler"
	"example.com/backend/examples/inventory/internal/stock"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

func installCommitBarrier(t *testing.T, admin *pgx.Conn, table string, lockID int64) {
	t.Helper()
	ctx := t.Context()
	if _, err := admin.Exec(ctx, `CREATE FUNCTION app.inventory_commit_barrier() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	PERFORM set_config('lock_timeout', '3s', true);
	PERFORM pg_advisory_xact_lock(`+strconv.FormatInt(lockID, 10)+`);
	RETURN NEW;
END;
$$;
CREATE CONSTRAINT TRIGGER inventory_commit_barrier
	AFTER INSERT ON app.`+table+` DEFERRABLE INITIALLY DEFERRED
	FOR EACH ROW EXECUTE FUNCTION app.inventory_commit_barrier();`); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "SELECT pg_advisory_lock($1)", lockID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_, _ = admin.Exec(cleanCtx, "SELECT pg_advisory_unlock_all()")
		_, _ = admin.Exec(cleanCtx, "DROP TRIGGER IF EXISTS inventory_commit_barrier ON app."+table+"; DROP FUNCTION IF EXISTS app.inventory_commit_barrier()")
	})
}

func waitCommitBlocked(t *testing.T, admin *pgx.Conn, blockerPID uint32) {
	t.Helper()
	pgtest.AwaitSQL(t, admin, 5*time.Second, 5*time.Millisecond, `SELECT EXISTS (
		SELECT FROM pg_stat_activity
		WHERE usename = 'inventory_app' AND state = 'active'
		  AND lower(query) = 'commit' AND $1 = ANY(pg_blocking_pids(pid))
	)`, blockerPID)
}

func mountStore(t *testing.T, store stock.Store, actor stock.Actor) http.HandlerFunc {
	t.Helper()
	server, err := rest.NewServer(rest.RestConf{})
	if err != nil {
		t.Fatal(err)
	}
	handler.Register(server, store, 4096, func(*http.Request) (stock.Actor, bool) {
		return actor, true
	})
	router, err := rest.NewServerless(server)
	if err != nil {
		t.Fatal(err)
	}
	return router.Serve
}

func TestInventoryCommitOutcomeUnknown(t *testing.T) {
	w := newWarehouse(t)
	tenant := uuid.NewV7()
	actor := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}
	buyer2 := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}
	recoveryStore := stock.Store{DB: w.app, Authorize: allowAuthorizer}

	t.Run("reserve_commit_reply_lost", func(t *testing.T) {
		ctx := t.Context()
		sku := "LOSS-RES-1"
		w.seed(t, tenant, sku, 1)
		poolCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		gate := w.cluster.Gate(t, "inventory_app")
		gate.Config.MaxConns = 1
		gatedPool, err := postgres.NewPool(poolCtx, "inventory", gate.Config)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(gatedPool.Close)
		if err := gatedPool.Ping(poolCtx); err != nil {
			t.Fatal(err)
		}

		operator, err := pgx.Connect(ctx, w.cluster.AdminDSN("inventory"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanCtx, stop := cleanupContext(t)
			defer stop()
			_ = operator.Close(cleanCtx)
		})
		installCommitBarrier(t, operator, "stock_reservation", 9101)

		serveGated := mountStore(t, stock.Store{DB: gatedPool, Authorize: allowAuthorizer}, actor)
		orderID := uuid.NewV7()
		key := uuid.NewV7()
		body := `{"orderId":"` + orderID.String() + `","sku":"` + sku + `","quantity":1}`
		rec := httptest.NewRecorder()
		reqCtx, cancelReq := context.WithCancel(ctx)
		var wg sync.WaitGroup
		t.Cleanup(func() {
			cancelReq()
			gate.Drop()
			cleanCtx, stop := cleanupContext(t)
			defer stop()
			_, _ = operator.Exec(cleanCtx, "SELECT pg_advisory_unlock_all()")
			wg.Wait()
		})
		wg.Go(func() {
			req := httptest.NewRequestWithContext(reqCtx, http.MethodPost, "/v1/reservations", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", `"`+key.String()+`"`)
			serveGated(rec, req)
		})

		waitCommitBlocked(t, operator, operator.PgConn().PID())
		gate.Hold()
		if _, err := operator.Exec(ctx, "SELECT pg_advisory_unlock(9101)"); err != nil {
			t.Fatal(err)
		}
		gate.Wait(t)

		var committedID uuid.UUID
		if err := w.admin.QueryRow(ctx, `SELECT reservation_id FROM app.stock_reservation
			WHERE tenant_id = $1 AND principal_id = $2 AND request_key = $3`,
			tenant, actor.PrincipalID, key).Scan(&committedID); err != nil {
			t.Fatalf("expected committed reservation before drop: %v", err)
		}
		w.assertConservation(t, tenant, sku, 1, 0)

		gate.Drop()
		wg.Wait()
		if rec.Code != http.StatusInternalServerError || rec.Header().Get("Location") != "" {
			t.Fatalf("lost commit response = %d location=%q body=%s, want 500 without Location", rec.Code, rec.Header().Get("Location"), rec.Body.String())
		}
		var problem struct {
			Code string `json:"code"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &problem); err != nil || problem.Code != "outcome_unknown" || strings.Contains(rec.Body.String(), committedID.String()) {
			t.Fatalf("unexpected problem body: %s", rec.Body.String())
		}

		serveRecovery := mountStore(t, recoveryStore, actor)
		retryReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/reservations", strings.NewReader(body))
		retryReq.Header.Set("Content-Type", "application/json")
		retryReq.Header.Set("Idempotency-Key", `"`+key.String()+`"`)
		retryRec := httptest.NewRecorder()
		serveRecovery(retryRec, retryReq)
		if retryRec.Code != http.StatusCreated || retryRec.Header().Get("Location") != "/v1/reservations/"+committedID.String() {
			t.Fatalf("recovery reserve = %d location=%q body=%s, want 201 for %s", retryRec.Code, retryRec.Header().Get("Location"), retryRec.Body.String(), committedID)
		}
		w.assertConservation(t, tenant, sku, 1, 0)
	})

	t.Run("release_commit_reply_lost_and_recaptured", func(t *testing.T) {
		ctx := t.Context()
		sku := "LOSS-REL-1"
		w.seed(t, tenant, sku, 1)
		order1 := uuid.NewV7()
		h1, _, err := recoveryStore.Reserve(ctx, actor, stock.ReserveRequest{OrderID: order1, SKU: sku, Quantity: 1, Key: uuid.NewV7()})
		if err != nil {
			t.Fatal(err)
		}

		poolCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		gate := w.cluster.Gate(t, "inventory_app")
		gate.Config.MaxConns = 1
		gatedPool, err := postgres.NewPool(poolCtx, "inventory", gate.Config)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(gatedPool.Close)
		if err := gatedPool.Ping(poolCtx); err != nil {
			t.Fatal(err)
		}

		operator, err := pgx.Connect(ctx, w.cluster.AdminDSN("inventory"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanCtx, stop := cleanupContext(t)
			defer stop()
			_ = operator.Close(cleanCtx)
		})
		installCommitBarrier(t, operator, "stock_reservation_decision", 9102)

		serveGated := mountStore(t, stock.Store{DB: gatedPool, Authorize: allowAuthorizer}, actor)
		relKey := uuid.NewV7()
		path := "/v1/reservations/" + h1.ID.String() + "/release"
		body := `{"orderId":"` + order1.String() + `","reason":"payment_declined","evidenceRef":"pay-loss-1"}`
		rec := httptest.NewRecorder()
		reqCtx, cancelReq := context.WithCancel(ctx)
		var wg sync.WaitGroup
		t.Cleanup(func() {
			cancelReq()
			gate.Drop()
			cleanCtx, stop := cleanupContext(t)
			defer stop()
			_, _ = operator.Exec(cleanCtx, "SELECT pg_advisory_unlock_all()")
			wg.Wait()
		})
		wg.Go(func() {
			req := httptest.NewRequestWithContext(reqCtx, http.MethodPost, path, strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", `"`+relKey.String()+`"`)
			serveGated(rec, req)
		})

		waitCommitBlocked(t, operator, operator.PgConn().PID())
		gate.Hold()
		if _, err := operator.Exec(ctx, "SELECT pg_advisory_unlock(9102)"); err != nil {
			t.Fatal(err)
		}
		gate.Wait(t)
		w.assertConservation(t, tenant, sku, 1, 1)

		gate.Drop()
		wg.Wait()
		var problem struct {
			Code string `json:"code"`
		}
		if rec.Code != http.StatusInternalServerError || json.Unmarshal(rec.Body.Bytes(), &problem) != nil || problem.Code != "outcome_unknown" {
			t.Fatalf("lost release commit = %d body=%s, want 500 outcome_unknown", rec.Code, rec.Body.String())
		}

		h2, _, err := recoveryStore.Reserve(ctx, buyer2, stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: sku, Quantity: 1, Key: uuid.NewV7()})
		if err != nil {
			t.Fatal(err)
		}
		w.assertConservation(t, tenant, sku, 1, 0)

		serveRecovery := mountStore(t, recoveryStore, actor)
		retryReq := httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader(body))
		retryReq.Header.Set("Content-Type", "application/json")
		retryReq.Header.Set("Idempotency-Key", `"`+relKey.String()+`"`)
		retryRec := httptest.NewRecorder()
		serveRecovery(retryRec, retryReq)
		if retryRec.Code != http.StatusOK {
			t.Fatalf("recovery release = %d body=%s, want 200", retryRec.Code, retryRec.Body.String())
		}
		gotH2, err := recoveryStore.Get(ctx, buyer2, h2.ID)
		if err != nil || gotH2.State != stock.StateReserved {
			t.Fatalf("H2 changed by recovered H1 release: res=%+v err=%v", gotH2, err)
		}
		w.assertConservation(t, tenant, sku, 1, 0)
	})

	t.Run("reserve_precommit_timeout_returns_504_and_leaves_no_rows", func(t *testing.T) {
		ctx := t.Context()
		sku := "TIMEOUT-1"
		w.seed(t, tenant, sku, 1)
		blocker, err := pgx.Connect(ctx, w.cluster.AdminDSN("inventory"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanCtx, stop := cleanupContext(t)
			defer stop()
			_ = blocker.Close(cleanCtx)
		})
		tx, err := blocker.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = postgres.Rollback(ctx, tx) }()
		if _, err := tx.Exec(ctx, "SELECT FROM app.stock_item WHERE tenant_id = $1 AND sku = $2 FOR NO KEY UPDATE", tenant, sku); err != nil {
			t.Fatal(err)
		}

		serve := mountStore(t, recoveryStore, actor)
		reqCtx, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
		defer cancel()
		req := httptest.NewRequestWithContext(reqCtx, http.MethodPost, "/v1/reservations",
			strings.NewReader(`{"orderId":"`+uuid.NewV7().String()+`","sku":"`+sku+`","quantity":1}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+uuid.NewV7().String()+`"`)
		rec := httptest.NewRecorder()
		serve(rec, req)
		if rec.Code != http.StatusGatewayTimeout || strings.Contains(rec.Body.String(), "outcome_unknown") {
			t.Fatalf("blocked HTTP reserve = %d body=%s, want 504 without outcome_unknown", rec.Code, rec.Body.String())
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		w.assertConservation(t, tenant, sku, 1, 1)
	})

	t.Run("lock_timeout_returns_503_before_client_deadline", func(t *testing.T) {
		ctx := t.Context()
		sku := "LOCK-TIMEOUT-1"
		w.seed(t, tenant, sku, 1)
		blocker, err := pgx.Connect(ctx, w.cluster.AdminDSN("inventory"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanCtx, stop := cleanupContext(t)
			defer stop()
			_ = blocker.Close(cleanCtx)
		})
		tx, err := blocker.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = postgres.Rollback(ctx, tx) }()
		if _, err := tx.Exec(ctx, "SELECT FROM app.stock_item WHERE tenant_id = $1 AND sku = $2 FOR NO KEY UPDATE", tenant, sku); err != nil {
			t.Fatal(err)
		}

		serve := mountStore(t, recoveryStore, actor)
		reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		req := httptest.NewRequestWithContext(reqCtx, http.MethodPost, "/v1/reservations",
			strings.NewReader(`{"orderId":"`+uuid.NewV7().String()+`","sku":"`+sku+`","quantity":1}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+uuid.NewV7().String()+`"`)
		rec := httptest.NewRecorder()
		start := time.Now()
		serve(rec, req)
		elapsed := time.Since(start)
		var problem struct {
			Code string `json:"code"`
		}
		if rec.Code != http.StatusServiceUnavailable || elapsed < 550*time.Millisecond || reqCtx.Err() != nil ||
			json.Unmarshal(rec.Body.Bytes(), &problem) != nil || problem.Code != "dependency_unavailable" ||
			strings.Contains(rec.Body.String(), "outcome_unknown") {
			t.Fatalf("lock_timeout HTTP reserve = %d in %v ctxErr=%v body=%s, want 503 dependency_unavailable from PG 650ms lock_timeout",
				rec.Code, elapsed, reqCtx.Err(), rec.Body.String())
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		w.assertConservation(t, tenant, sku, 1, 1)

		orderID := uuid.NewV7()
		hold, _, err := recoveryStore.Reserve(ctx, actor, stock.ReserveRequest{
			OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.NewV7(),
		})
		if err != nil {
			t.Fatal(err)
		}
		relTx, err := blocker.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = postgres.Rollback(ctx, relTx) }()
		if _, err := relTx.Exec(ctx, "SELECT FROM app.stock_item WHERE tenant_id = $1 AND sku = $2 FOR NO KEY UPDATE", tenant, sku); err != nil {
			t.Fatal(err)
		}
		relCtx, relCancel := context.WithTimeout(ctx, 2*time.Second)
		defer relCancel()
		relReq := httptest.NewRequestWithContext(relCtx, http.MethodPost, "/v1/reservations/"+hold.ID.String()+"/release",
			strings.NewReader(`{"orderId":"`+orderID.String()+`","reason":"payment_declined","evidenceRef":"lock-rel-1"}`))
		relReq.Header.Set("Content-Type", "application/json")
		relReq.Header.Set("Idempotency-Key", `"`+uuid.NewV7().String()+`"`)
		relRec := httptest.NewRecorder()
		relStart := time.Now()
		serve(relRec, relReq)
		relElapsed := time.Since(relStart)
		problem.Code = ""
		if relRec.Code != http.StatusServiceUnavailable || relElapsed < 550*time.Millisecond || relCtx.Err() != nil ||
			json.Unmarshal(relRec.Body.Bytes(), &problem) != nil || problem.Code != "dependency_unavailable" ||
			strings.Contains(relRec.Body.String(), "outcome_unknown") {
			t.Fatalf("lock_timeout HTTP release = %d in %v ctxErr=%v body=%s, want 503 dependency_unavailable from PG 650ms lock_timeout",
				relRec.Code, relElapsed, relCtx.Err(), relRec.Body.String())
		}
		if err := relTx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		w.assertConservation(t, tenant, sku, 1, 0)
	})

	t.Run("busy_single_slot_pool_returns_503_and_recovers", func(t *testing.T) {
		ctx := t.Context()
		poolCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		cfg := w.cluster.Config("inventory_app")
		cfg.MaxConns = 1
		oneSlot, err := postgres.NewPool(poolCtx, "inventory", cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(oneSlot.Close)

		w.seed(t, tenant, "OWN-1", 1)
		serve := mountStore(t, stock.Store{DB: oneSlot, Authorize: allowAuthorizer}, actor)

		held, err := oneSlot.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		releaseHeld := sync.OnceFunc(held.Release)
		defer releaseHeld()
		busyReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/reservations",
			strings.NewReader(`{"orderId":"`+uuid.NewV7().String()+`","sku":"OWN-1","quantity":1}`))
		busyReq.Header.Set("Content-Type", "application/json")
		busyReq.Header.Set("Idempotency-Key", `"`+uuid.NewV7().String()+`"`)
		busyRec := httptest.NewRecorder()
		start := time.Now()
		serve(busyRec, busyReq)
		elapsed := time.Since(start)
		releaseHeld()

		var problem struct {
			Code string `json:"code"`
		}
		if busyRec.Code != http.StatusServiceUnavailable || elapsed >= 500*time.Millisecond ||
			json.Unmarshal(busyRec.Body.Bytes(), &problem) != nil || problem.Code != "dependency_unavailable" {
			t.Fatalf("busy pool HTTP Reserve = %d in %v body=%s, want 503 dependency_unavailable under 500ms",
				busyRec.Code, elapsed, busyRec.Body.String())
		}
		if oneSlot.Stat().AcquiredConns() != 0 {
			t.Fatalf("busy pool leaked %d connections", oneSlot.Stat().AcquiredConns())
		}

		orderID := uuid.NewV7()
		beforeRes := oneSlot.Stat().AcquireCount()
		resReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/reservations",
			strings.NewReader(`{"orderId":"`+orderID.String()+`","sku":"OWN-1","quantity":1}`))
		resReq.Header.Set("Content-Type", "application/json")
		resReq.Header.Set("Idempotency-Key", `"`+uuid.NewV7().String()+`"`)
		resRec := httptest.NewRecorder()
		serve(resRec, resReq)
		if resRec.Code != http.StatusCreated || oneSlot.Stat().AcquireCount()-beforeRes != 1 {
			t.Fatalf("fresh Reserve = %d acquires=%d body=%s, want 201 and 1 acquire",
				resRec.Code, oneSlot.Stat().AcquireCount()-beforeRes, resRec.Body.String())
		}
		var created stock.Reservation
		if err := json.Unmarshal(resRec.Body.Bytes(), &created); err != nil {
			t.Fatal(err)
		}

		beforeRel := oneSlot.Stat().AcquireCount()
		relReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/reservations/"+created.ID.String()+"/release",
			strings.NewReader(`{"orderId":"`+orderID.String()+`","reason":"payment_declined","evidenceRef":"pay-own-1"}`))
		relReq.Header.Set("Content-Type", "application/json")
		relReq.Header.Set("Idempotency-Key", `"`+uuid.NewV7().String()+`"`)
		relRec := httptest.NewRecorder()
		serve(relRec, relReq)
		if relRec.Code != http.StatusOK || oneSlot.Stat().AcquireCount()-beforeRel != 1 {
			t.Fatalf("fresh Release = %d acquires=%d body=%s, want 200 and 1 acquire",
				relRec.Code, oneSlot.Stat().AcquireCount()-beforeRel, relRec.Body.String())
		}
		w.assertConservation(t, tenant, "OWN-1", 1, 1)
	})

	t.Run("authorizer_panic_releases_single_slot_pool", func(t *testing.T) {
		ctx := t.Context()
		poolCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		cfg := w.cluster.Config("inventory_app")
		cfg.MaxConns = 1
		oneSlot, err := postgres.NewPool(poolCtx, "inventory", cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(oneSlot.Close)

		w.seed(t, tenant, "PANIC-1", 1)
		shouldPanic := true
		panicStore := stock.Store{
			DB: oneSlot,
			Authorize: func(context.Context, idempotency.RowQuerier, stock.Actor, stock.Action, stock.Reservation) error {
				if shouldPanic {
					panic("synthetic authorizer panic")
				}
				return nil
			},
		}
		expectPanic := func(name string, fn func()) {
			t.Helper()
			defer func() {
				if recover() == nil {
					t.Fatalf("expected panic during %s", name)
				}
			}()
			fn()
		}
		expectPanic("Reserve lookup", func() {
			_, _, _ = panicStore.Reserve(ctx, actor, stock.ReserveRequest{
				OrderID: uuid.NewV7(), SKU: "PANIC-1", Quantity: 1, Key: uuid.NewV7(),
			})
		})
		if oneSlot.Stat().AcquiredConns() != 0 {
			t.Fatalf("leaked connection after Reserve lookup panic: acquired=%d", oneSlot.Stat().AcquiredConns())
		}
		shouldPanic = false
		orderP := uuid.NewV7()
		resP, _, err := panicStore.Reserve(ctx, actor, stock.ReserveRequest{
			OrderID: orderP, SKU: "PANIC-1", Quantity: 1, Key: uuid.NewV7(),
		})
		if err != nil {
			t.Fatalf("pool unusable after Reserve panic: %v", err)
		}
		shouldPanic = true
		expectPanic("Release lookup", func() {
			_, _ = panicStore.Release(ctx, actor, stock.DecisionRequest{
				ReservationID: resP.ID, OrderID: orderP, Key: uuid.NewV7(),
				Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-panic",
			})
		})
		if oneSlot.Stat().AcquiredConns() != 0 {
			t.Fatalf("leaked connection after Release lookup panic: acquired=%d", oneSlot.Stat().AcquiredConns())
		}
		shouldPanic = false
		if _, err := panicStore.Release(ctx, actor, stock.DecisionRequest{
			ReservationID: resP.ID, OrderID: orderP, Key: uuid.NewV7(),
			Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-panic",
		}); err != nil {
			t.Fatalf("pool unusable after Release panic: %v", err)
		}
		w.assertConservation(t, tenant, "PANIC-1", 1, 1)
	})
}
