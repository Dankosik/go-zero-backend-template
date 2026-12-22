//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/inventory/internal/handler"
	"example.com/backend/examples/inventory/internal/stock"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

func installCommitBarrier(t *testing.T, admin *pgx.Conn, table string, lockID int64) {
	t.Helper()
	ctx := t.Context()
	if _, err := admin.Exec(ctx, `CREATE FUNCTION app.inventory_commit_barrier() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	PERFORM set_config('lock_timeout', '3s', true);
	PERFORM pg_advisory_xact_lock(`+itoa(lockID)+`);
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
		cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = admin.Exec(cleanCtx, "SELECT pg_advisory_unlock_all()")
		_, _ = admin.Exec(cleanCtx, "DROP TRIGGER IF EXISTS inventory_commit_barrier ON app."+table+"; DROP FUNCTION IF EXISTS app.inventory_commit_barrier()")
	})
}

func itoa(v int64) string {
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

func waitCommitBlocked(t *testing.T, admin *pgx.Conn, blockerPID uint32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		var waiting bool
		err := admin.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM pg_stat_activity
			WHERE usename = 'inventory_app' AND state = 'active'
			  AND lower(query) = 'commit' AND $1 = ANY(pg_blocking_pids(pid))
		)`, blockerPID).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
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
	ctx := t.Context()
	tenant := uuid.Must(uuid.NewV7())
	actor := stock.Actor{TenantID: tenant, PrincipalID: uuid.Must(uuid.NewV7())}
	buyer2 := stock.Actor{TenantID: tenant, PrincipalID: uuid.Must(uuid.NewV7())}
	recoveryStore := stock.Store{DB: w.app, Authorize: allowAuthorizer}

	t.Run("reserve_commit_reply_lost", func(t *testing.T) {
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
		defer gatedPool.Close()

		operator, err := pgx.Connect(ctx, w.cluster.AdminDSN("inventory"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = operator.Close(context.Background()) })
		installCommitBarrier(t, operator, "stock_reservation", 9101)

		serveGated := mountStore(t, stock.Store{DB: gatedPool, Authorize: allowAuthorizer}, actor)
		orderID := uuid.Must(uuid.NewV7())
		key := uuid.Must(uuid.NewV7())
		body := `{"orderId":"` + orderID.String() + `","sku":"` + sku + `","quantity":1}`
		rec := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/reservations", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", `"`+key.String()+`"`)
			serveGated(rec, req)
		}()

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
		<-done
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
		sku := "LOSS-REL-1"
		w.seed(t, tenant, sku, 1)
		order1 := uuid.Must(uuid.NewV7())
		h1, _, err := recoveryStore.Reserve(ctx, actor, stock.ReserveRequest{OrderID: order1, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7())})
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
		defer gatedPool.Close()

		operator, err := pgx.Connect(ctx, w.cluster.AdminDSN("inventory"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = operator.Close(context.Background()) })
		installCommitBarrier(t, operator, "stock_reservation_decision", 9102)

		serveGated := mountStore(t, stock.Store{DB: gatedPool, Authorize: allowAuthorizer}, actor)
		relKey := uuid.Must(uuid.NewV7())
		path := "/v1/reservations/" + h1.ID.String() + "/release"
		body := `{"orderId":"` + order1.String() + `","reason":"payment_declined","evidenceRef":"pay-loss-1"}`
		rec := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", `"`+relKey.String()+`"`)
			serveGated(rec, req)
		}()

		waitCommitBlocked(t, operator, operator.PgConn().PID())
		gate.Hold()
		if _, err := operator.Exec(ctx, "SELECT pg_advisory_unlock(9102)"); err != nil {
			t.Fatal(err)
		}
		gate.Wait(t)
		w.assertConservation(t, tenant, sku, 1, 1)

		gate.Drop()
		<-done
		var problem struct {
			Code string `json:"code"`
		}
		if rec.Code != http.StatusInternalServerError || json.Unmarshal(rec.Body.Bytes(), &problem) != nil || problem.Code != "outcome_unknown" {
			t.Fatalf("lost release commit = %d body=%s, want 500 outcome_unknown", rec.Code, rec.Body.String())
		}

		h2, _, err := recoveryStore.Reserve(ctx, buyer2, stock.ReserveRequest{OrderID: uuid.Must(uuid.NewV7()), SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7())})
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

	t.Run("reserve_precommit_timeout_leaves_no_rows", func(t *testing.T) {
		sku := "TIMEOUT-1"
		w.seed(t, tenant, sku, 1)
		blocker, err := pgx.Connect(ctx, w.cluster.AdminDSN("inventory"))
		if err != nil {
			t.Fatal(err)
		}
		defer blocker.Close(context.Background())
		tx, err := blocker.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		if _, err := tx.Exec(ctx, "SELECT FROM app.stock_item WHERE tenant_id = $1 AND sku = $2 FOR NO KEY UPDATE", tenant, sku); err != nil {
			t.Fatal(err)
		}

		reqCtx, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
		defer cancel()
		_, _, err = recoveryStore.Reserve(reqCtx, actor, stock.ReserveRequest{
			OrderID: uuid.Must(uuid.NewV7()), SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if !errors.Is(err, stock.ErrDependencyTimeout) && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("blocked reserve returned %v, want timeout", err)
		}
		if errors.Is(err, postgres.ErrCommitUnknown) || errors.Is(err, idempotency.ErrUnresolved) {
			t.Fatalf("pre-commit timeout misclassified as unknown: %v", err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		w.assertConservation(t, tenant, sku, 1, 1)
	})
}
