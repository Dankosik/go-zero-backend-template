//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/inventory/internal/handler"
	"example.com/backend/examples/inventory/internal/stock"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/tests/fixtures/pgtest"
)

func cleanupContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
}

type warehouse struct {
	cluster *pgtest.Cluster
	admin   *pgxpool.Pool
	app     *pgxpool.Pool
	rrApp   *pgxpool.Pool
}

func newWarehouse(t *testing.T) *warehouse {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "..", "inventory", "app")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, cluster.AdminDSN("inventory"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	app, err := postgres.NewPool(ctx, "inventory", cluster.Config("inventory_app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(app.Close)
	rrCfg, err := pgxpool.ParseConfig(cluster.DSN("inventory_app"))
	if err != nil {
		t.Fatal(err)
	}
	rrCfg.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"
	rrApp, err := pgxpool.NewWithConfig(ctx, rrCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rrApp.Close)
	warmPool(t, ctx, app, 2)
	warmPool(t, ctx, rrApp, 2)
	return &warehouse{cluster: cluster, admin: admin, app: app, rrApp: rrApp}
}

func warmPool(t *testing.T, ctx context.Context, pool *pgxpool.Pool, n int) {
	t.Helper()
	conns := make([]*pgxpool.Conn, 0, n)
	for range n {
		c, err := pool.Acquire(ctx)
		if err != nil {
			for _, held := range conns {
				held.Release()
			}
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	for _, c := range conns {
		c.Release()
	}
}

func (w *warehouse) seed(t *testing.T, tenant uuid.UUID, sku string, available int64) {
	t.Helper()
	if _, err := w.admin.Exec(t.Context(),
		"INSERT INTO app.stock_item (tenant_id, sku, available) VALUES ($1, $2, $3)",
		tenant, sku, available); err != nil {
		t.Fatal(err)
	}
}

func (w *warehouse) assertConservation(t *testing.T, tenant uuid.UUID, sku string, wantTotal, wantAvailable int64) {
	t.Helper()
	var available, openQty, confirmedQty int64
	err := w.admin.QueryRow(t.Context(), `SELECT i.available,
		COALESCE(SUM(r.quantity) FILTER (WHERE d.reservation_id IS NULL), 0),
		COALESCE(SUM(r.quantity) FILTER (WHERE d.outcome = 'confirmed'), 0)
		FROM app.stock_item i
		LEFT JOIN app.stock_reservation r ON r.tenant_id = i.tenant_id AND r.sku = i.sku
		LEFT JOIN app.stock_reservation_decision d ON d.tenant_id = r.tenant_id AND d.reservation_id = r.reservation_id
		WHERE i.tenant_id = $1 AND i.sku = $2
		GROUP BY i.available`, tenant, sku).Scan(&available, &openQty, &confirmedQty)
	if err != nil {
		t.Fatal(err)
	}
	if available != wantAvailable || available+openQty+confirmedQty != wantTotal {
		t.Fatalf("conservation failed for %s: available=%d (want %d), open=%d, confirmed=%d, total=%d (want %d)",
			sku, available, wantAvailable, openQty, confirmedQty, available+openQty+confirmedQty, wantTotal)
	}
}

func (w *warehouse) runWhileBlocked(t *testing.T, hold func(pgx.Tx), contend func(), whileBlocked func(), rollback bool) {
	t.Helper()
	ctx := t.Context()
	holder, err := w.rrApp.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Release()
	tx, err := holder.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	defer func() {
		_ = postgres.Rollback(ctx, tx)
		wg.Wait()
	}()
	hold(tx)

	done := make(chan struct{})
	wg.Go(func() {
		defer close(done)
		contend()
	})
	waitBlocked(t, w.admin, holder.Conn().PgConn().PID(), "inventory_app", done)
	if whileBlocked != nil {
		whileBlocked()
	}
	if rollback {
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	} else if err := postgres.Commit(ctx, tx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
}

func allowAuthorizer(context.Context, idempotency.RowQuerier, stock.Actor, stock.Action, stock.Reservation) error {
	return nil
}

type sqlTrace struct {
	mu   sync.Mutex
	sqls []string
}

func (s *sqlTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	s.mu.Lock()
	s.sqls = append(s.sqls, q.SQL)
	s.mu.Unlock()
	return ctx
}

func (*sqlTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (s *sqlTrace) reset() {
	s.mu.Lock()
	s.sqls = nil
	s.mu.Unlock()
}

func (s *sqlTrace) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sqls)
}

func waitBlocked(t *testing.T, admin *pgxpool.Pool, holderPID uint32, waiterRole string, done <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pending := errors.New("waiting for lock")
	earlyReturn := errors.New("contender completed without waiting on holder lock")
	if _, err := backoff.Retry(ctx, func() (struct{}, error) {
		var waiting bool
		if err := admin.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM pg_stat_activity
			WHERE usename = $2 AND pid <> $1 AND $1 = ANY(pg_blocking_pids(pid))
		)`, holderPID, waiterRole).Scan(&waiting); err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		if waiting {
			return struct{}{}, nil
		}
		select {
		case <-done:
			return struct{}{}, backoff.Permanent(earlyReturn)
		default:
			return struct{}{}, pending
		}
	}, backoff.WithBackOff(backoff.NewConstantBackOff(5*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatal(err)
	}
}

func TestInventoryReservations(t *testing.T) {
	w := newWarehouse(t)
	t.Run("migration_and_access", w.testMigrationAndAccess)
	t.Run("last_unit_contention", w.testLastUnitContention)
	t.Run("confirm_and_release", w.testConfirmAndRelease)
	t.Run("TestInventoryHTTPWorkflow", w.testInventoryHTTPWorkflow)
}

func (w *warehouse) testMigrationAndAccess(t *testing.T) {
	ctx := t.Context()
	out, err := w.cluster.Migration(t, "..", "inventory").CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != "applied=0" {
		t.Fatalf("repeat migration got %q (%v), want applied=0", string(out), err)
	}

	store := stock.Store{DB: w.app, Authorize: allowAuthorizer}
	if err := store.CheckStartup(ctx); err != nil {
		t.Fatalf("CheckStartup failed: %v", err)
	}
	if !store.Ready(ctx) {
		t.Fatal("Ready = false, want true")
	}

	for _, tc := range []struct {
		name   string
		revoke string
		grant  string
	}{
		{"update_available", "REVOKE UPDATE (available) ON app.stock_item FROM inventory_app", "GRANT UPDATE (available) ON app.stock_item TO inventory_app"},
		{"select_evidence", "REVOKE SELECT (evidence_ref) ON app.stock_reservation_decision FROM inventory_app", "GRANT SELECT (evidence_ref) ON app.stock_reservation_decision TO inventory_app"},
		{"insert_quantity", "REVOKE INSERT (quantity) ON app.stock_reservation FROM inventory_app", "GRANT INSERT (quantity) ON app.stock_reservation TO inventory_app"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			subCtx := t.Context()
			if _, err := w.admin.Exec(subCtx, tc.revoke); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				cleanCtx, cancel := cleanupContext(t)
				defer cancel()
				_, _ = w.admin.Exec(cleanCtx, tc.grant)
			})
			if store.Ready(subCtx) {
				t.Fatalf("Ready stayed true after %s", tc.revoke)
			}
			if _, err := w.admin.Exec(subCtx, tc.grant); err != nil {
				t.Fatal(err)
			}
			if !store.Ready(subCtx) {
				t.Fatalf("Ready stayed false after %s", tc.grant)
			}
		})
	}

	t.Run("read_only_session", func(t *testing.T) {
		subCtx := t.Context()
		poolCtx, cancel := context.WithTimeout(subCtx, 10*time.Second)
		defer cancel()
		cfg := w.cluster.Config("inventory_app")
		cfg.MaxConns = 1
		roPool, err := postgres.NewPool(poolCtx, "inventory", cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(roPool.Close)
		if _, err := roPool.Exec(subCtx, "SET default_transaction_read_only = on"); err != nil {
			t.Fatal(err)
		}
		roStore := stock.Store{DB: roPool, Authorize: allowAuthorizer}
		if roStore.Ready(subCtx) {
			t.Fatal("Ready = true on read-only session")
		}
	})

	t.Run("denied_dml", func(t *testing.T) {
		subCtx := t.Context()
		for _, sql := range []string{
			"UPDATE app.stock_reservation SET quantity = 99",
			"DELETE FROM app.stock_reservation",
			"UPDATE app.stock_reservation_decision SET outcome = 'released'",
			"DELETE FROM app.stock_reservation_decision",
			"INSERT INTO app.stock_reservation (tenant_id, reservation_id, order_id, principal_id, request_key, sku, quantity, created_at) VALUES (gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),'X',1,now())",
			"INSERT INTO app.stock_reservation_decision (tenant_id, reservation_id, principal_id, request_key, outcome, reason, evidence_ref, decided_at) VALUES (gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),'released','payment_declined','p1',now())",
		} {
			_, err := w.app.Exec(subCtx, sql)
			if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.InsufficientPrivilege {
				t.Fatalf("%q returned %v, want SQLSTATE 42501", sql, err)
			}
		}
	})
}

func (w *warehouse) testLastUnitContention(t *testing.T) {
	tenant := uuid.NewV7()
	actor1 := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}
	actor2 := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}

	for _, tc := range []struct {
		name     string
		sku      string
		rollback bool
	}{
		{"commit", "LAST-COMMIT", false},
		{"rollback", "LAST-ROLLBACK", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			w.seed(t, tenant, tc.sku, 1)
			var mu sync.Mutex
			denied := make(map[uuid.UUID]bool)
			auth := func(_ context.Context, _ idempotency.RowQuerier, _ stock.Actor, _ stock.Action, target stock.Reservation) error {
				mu.Lock()
				defer mu.Unlock()
				if target.ID != uuid.Nil() && denied[target.ID] {
					return stock.ErrForbidden
				}
				return nil
			}
			store := stock.Store{DB: w.rrApp, Authorize: auth}

			req1 := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: tc.sku, Quantity: 1, Key: uuid.NewV7()}
			req2 := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: tc.sku, Quantity: 1, Key: uuid.NewV7()}
			var (
				res1     stock.Reservation
				res2     stock.Reservation
				outcome2 idempotency.Outcome
				err2     error
			)
			w.runWhileBlocked(t, func(tx pgx.Tx) {
				var changed1 bool
				var err error
				res1, changed1, err = stock.ReserveTx(ctx, tx, actor1, req1, auth)
				if err != nil || !changed1 {
					t.Fatalf("first ReserveTx failed: changed=%v err=%v", changed1, err)
				}
			}, func() {
				res2, outcome2, err2 = store.Reserve(ctx, actor2, req2)
			}, nil, tc.rollback)

			w.assertConservation(t, tenant, tc.sku, 1, 0)
			if tc.rollback {
				if err2 != nil || outcome2 != idempotency.OutcomeCreated || res2.ID == uuid.Nil() {
					t.Fatalf("second reserve after rollback: res=%+v outcome=%q err=%v", res2, outcome2, err2)
				}
				var ok bool
				if err := w.admin.QueryRow(ctx, `SELECT count(*) = 1 AND bool_and(reservation_id = $2 AND order_id = $3 AND quantity = 1)
					FROM app.stock_reservation WHERE tenant_id = $1 AND sku = $4`,
					tenant, res2.ID, req2.OrderID, tc.sku).Scan(&ok); err != nil || !ok {
					t.Fatalf("expected only second reservation after rollback: ok=%v err=%v", ok, err)
				}
				return
			}

			if !errors.Is(err2, stock.ErrUnavailable) {
				t.Fatalf("losing reserve returned %v, want ErrUnavailable", err2)
			}
			var ok bool
			if err := w.admin.QueryRow(ctx, `SELECT count(*) = 1 AND bool_and(reservation_id = $2 AND order_id = $3 AND quantity = 1)
				FROM app.stock_reservation WHERE tenant_id = $1 AND sku = $4`,
				tenant, res1.ID, req1.OrderID, tc.sku).Scan(&ok); err != nil || !ok {
				t.Fatalf("expected only first reservation after commit: ok=%v err=%v", ok, err)
			}

			t.Cleanup(func() {
				cleanCtx, cancel := cleanupContext(t)
				defer cancel()
				_, _ = w.admin.Exec(cleanCtx, `GRANT INSERT (tenant_id, reservation_id, order_id, principal_id, request_key, sku, quantity) ON app.stock_reservation TO inventory_app;
					GRANT UPDATE (available) ON app.stock_item TO inventory_app`)
			})
			if _, err := w.admin.Exec(ctx, "REVOKE INSERT ON app.stock_reservation FROM inventory_app; REVOKE UPDATE (available) ON app.stock_item FROM inventory_app"); err != nil {
				t.Fatal(err)
			}
			replayed, replayOutcome, err := store.Reserve(ctx, actor1, req1)
			if _, restoreErr := w.admin.Exec(ctx, `GRANT INSERT (tenant_id, reservation_id, order_id, principal_id, request_key, sku, quantity) ON app.stock_reservation TO inventory_app;
				GRANT UPDATE (available) ON app.stock_item TO inventory_app`); restoreErr != nil {
				t.Fatal(restoreErr)
			}
			if err != nil || replayOutcome != idempotency.OutcomeReplayed || replayed.ID != res1.ID {
				t.Fatalf("replay at available=0 failed: res=%+v outcome=%q err=%v", replayed, replayOutcome, err)
			}

			for _, mismatchReq := range []stock.ReserveRequest{
				{OrderID: req1.OrderID, SKU: tc.sku, Quantity: 2, Key: req1.Key},
				{OrderID: uuid.NewV7(), SKU: tc.sku, Quantity: 1, Key: req1.Key},
				{OrderID: req1.OrderID, SKU: "NONEXISTENT-SKU", Quantity: 1, Key: req1.Key},
			} {
				if _, _, err := store.Reserve(ctx, actor1, mismatchReq); !errors.Is(err, idempotency.ErrMismatch) {
					t.Fatalf("mismatch replay %+v returned %v, want ErrMismatch", mismatchReq, err)
				}
			}

			mu.Lock()
			denied[res1.ID] = true
			mu.Unlock()
			changedReq := stock.ReserveRequest{OrderID: req1.OrderID, SKU: tc.sku, Quantity: 2, Key: req1.Key}
			if _, _, err := store.Reserve(ctx, actor1, changedReq); !errors.Is(err, stock.ErrForbidden) {
				t.Fatalf("revoked replay returned %v, want ErrForbidden before ErrMismatch", err)
			}
			mu.Lock()
			delete(denied, res1.ID)
			mu.Unlock()

			missingReq := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: "NONEXISTENT-SKU", Quantity: 1, Key: uuid.NewV7()}
			if _, _, err := store.Reserve(ctx, actor1, missingReq); !errors.Is(err, stock.ErrUnavailable) {
				t.Fatalf("fresh missing SKU returned %v, want ErrUnavailable", err)
			}
			w.assertConservation(t, tenant, tc.sku, 1, 0)
		})
	}
}

func (w *warehouse) testConfirmAndRelease(t *testing.T) {
	tenant := uuid.NewV7()
	actor1 := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}
	actor2 := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}

	t.Run("confirm_blocks_late_release_and_second_keys", func(t *testing.T) {
		w.testConfirmBlocksLateRelease(t, tenant, actor1, actor2)
	})
	t.Run("concurrent_confirm_vs_release", func(t *testing.T) {
		w.testConcurrentConfirmVsRelease(t, tenant, actor1, actor2)
	})
	t.Run("release_retry_after_new_capture_and_key_reuse", func(t *testing.T) {
		w.testReleaseRetryAfterRecapture(t, tenant, actor1, actor2)
	})
	t.Run("release_vs_reserve_epq", func(t *testing.T) {
		w.testReleaseVsReserveEPQ(t, tenant, actor1, actor2)
	})
	t.Run("after_hooks_rollback", func(t *testing.T) {
		w.testAfterHooksRollback(t, tenant, actor1)
	})
	t.Run("read_only_decision_replay", func(t *testing.T) {
		w.testReadOnlyDecisionReplay(t, tenant, actor1)
	})
}

func (w *warehouse) testConfirmBlocksLateRelease(t *testing.T, tenant uuid.UUID, actor1, actor2 stock.Actor) {
	ctx := t.Context()
	sku := "CONFIRM-1"
	w.seed(t, tenant, sku, 1)
	store := stock.Store{DB: w.rrApp, Authorize: allowAuthorizer}
	orderID := uuid.NewV7()
	res, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.NewV7()})
	if err != nil {
		t.Fatal(err)
	}
	reader := oteltest.RecordMetrics(t)
	confirmKey := uuid.NewV7()
	dec, err := store.Confirm(ctx, actor1, stock.DecisionRequest{
		ReservationID: res.ID, OrderID: orderID, Key: confirmKey,
		Reason: stock.ReasonPaymentSettled, EvidenceRef: "pay-1",
	})
	if err != nil || dec.Outcome != stock.OutcomeConfirmed || dec.Replayed {
		t.Fatalf("Confirm failed: dec=%+v err=%v", dec, err)
	}
	replay, err := store.Confirm(ctx, actor1, stock.DecisionRequest{
		ReservationID: res.ID, OrderID: orderID, Key: confirmKey,
		Reason: stock.ReasonPaymentSettled, EvidenceRef: "pay-1",
	})
	if err != nil || !replay.Replayed || !replay.DecidedAt.Equal(dec.DecidedAt) {
		t.Fatalf("Confirm replay failed: dec=%+v err=%v", replay, err)
	}
	for _, tc := range []struct {
		actor    stock.Actor
		evidence string
	}{
		{actor2, "pay-1"},
		{actor1, "pay-1"},
		{actor2, "pay-other"},
	} {
		if _, err := store.Confirm(ctx, tc.actor, stock.DecisionRequest{
			ReservationID: res.ID, OrderID: orderID, Key: uuid.NewV7(),
			Reason: stock.ReasonPaymentSettled, EvidenceRef: tc.evidence,
		}); !errors.Is(err, stock.ErrAlreadyConfirmed) {
			t.Fatalf("Confirm second key (%+v) = %v, want ErrAlreadyConfirmed", tc, err)
		}
	}
	if _, err := store.Confirm(ctx, actor1, stock.DecisionRequest{
		ReservationID: res.ID, OrderID: orderID, Key: confirmKey,
		Reason: stock.ReasonPaymentSettled, EvidenceRef: "pay-other",
	}); !errors.Is(err, idempotency.ErrMismatch) {
		t.Fatalf("Confirm same key different evidence = %v, want ErrMismatch", err)
	}
	if _, err := store.Confirm(ctx, actor1, stock.DecisionRequest{
		ReservationID: res.ID, OrderID: uuid.NewV7(), Key: confirmKey,
		Reason: stock.ReasonPaymentSettled, EvidenceRef: "pay-1",
	}); !errors.Is(err, idempotency.ErrMismatch) {
		t.Fatalf("Confirm same key different orderID = %v, want ErrMismatch", err)
	}
	outcomes := map[string]int64{}
	for _, point := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total") {
		op, _ := point.Attributes.Value("operation")
		if op.AsString() == "stock.confirm" {
			outcome, _ := point.Attributes.Value("op_outcome")
			outcomes[outcome.AsString()] += point.Value
		}
	}
	if outcomes["created"] != 1 || outcomes["replayed"] != 1 || outcomes["mismatch"] != 2 {
		t.Fatalf("confirm outcomes = %v, want one creation, one replay and two mismatches", outcomes)
	}
	if _, err := store.Release(ctx, actor1, stock.DecisionRequest{
		ReservationID: res.ID, OrderID: orderID, Key: uuid.NewV7(),
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-1",
	}); !errors.Is(err, stock.ErrAlreadyConfirmed) {
		t.Fatalf("late Release after Confirm = %v, want ErrAlreadyConfirmed", err)
	}
	got, err := store.Get(ctx, actor2, res.ID)
	if err != nil || got.State != stock.StateConfirmed || got.Reason != stock.ReasonPaymentSettled || got.EvidenceRef != "pay-1" || got.DecidedAt == nil {
		t.Fatalf("Get confirmed reservation = (res=%+v, err=%v)", got, err)
	}
	w.assertConservation(t, tenant, sku, 1, 0)
}

func (w *warehouse) testConcurrentConfirmVsRelease(t *testing.T, tenant uuid.UUID, actor1, actor2 stock.Actor) {
	for _, tc := range []struct {
		name         string
		sku          string
		holderAction stock.Outcome
		rollback     bool
	}{
		{"confirm_commits", "RACE-C-COMMIT", stock.OutcomeConfirmed, false},
		{"confirm_rollbacks", "RACE-C-ROLLBACK", stock.OutcomeConfirmed, true},
		{"release_commits", "RACE-R-COMMIT", stock.OutcomeReleased, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			w.seed(t, tenant, tc.sku, 1)
			store := stock.Store{DB: w.rrApp, Authorize: allowAuthorizer}
			orderID := uuid.NewV7()
			res, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: orderID, SKU: tc.sku, Quantity: 1, Key: uuid.NewV7()})
			if err != nil {
				t.Fatal(err)
			}

			var contenderErr error
			w.runWhileBlocked(t, func(tx pgx.Tx) {
				if tc.holderAction == stock.OutcomeConfirmed {
					if _, changed, err := stock.ConfirmTx(ctx, tx, actor1, stock.DecisionRequest{
						ReservationID: res.ID, OrderID: orderID, Key: uuid.NewV7(),
						Reason: stock.ReasonPaymentSettled, EvidenceRef: "pay-race",
					}, allowAuthorizer); err != nil || !changed {
						t.Fatalf("ConfirmTx failed: changed=%v err=%v", changed, err)
					}
					return
				}
				if _, changed, err := stock.ReleaseTx(ctx, tx, actor1, stock.DecisionRequest{
					ReservationID: res.ID, OrderID: orderID, Key: uuid.NewV7(),
					Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-race",
				}, allowAuthorizer); err != nil || !changed {
					t.Fatalf("ReleaseTx failed: changed=%v err=%v", changed, err)
				}
			}, func() {
				if tc.holderAction == stock.OutcomeConfirmed {
					_, contenderErr = store.Release(ctx, actor2, stock.DecisionRequest{
						ReservationID: res.ID, OrderID: orderID, Key: uuid.NewV7(),
						Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-race",
					})
					return
				}
				_, contenderErr = store.Confirm(ctx, actor2, stock.DecisionRequest{
					ReservationID: res.ID, OrderID: orderID, Key: uuid.NewV7(),
					Reason: stock.ReasonPaymentSettled, EvidenceRef: "pay-race",
				})
			}, nil, tc.rollback)

			switch {
			case tc.holderAction == stock.OutcomeConfirmed && !tc.rollback:
				if !errors.Is(contenderErr, stock.ErrAlreadyConfirmed) {
					t.Fatalf("contender err = %v, want ErrAlreadyConfirmed", contenderErr)
				}
				w.assertConservation(t, tenant, tc.sku, 1, 0)
			case tc.holderAction == stock.OutcomeConfirmed && tc.rollback:
				if contenderErr != nil {
					t.Fatalf("release after confirm rollback failed: %v", contenderErr)
				}
				w.assertConservation(t, tenant, tc.sku, 1, 1)
			default:
				if !errors.Is(contenderErr, stock.ErrAlreadyReleased) {
					t.Fatalf("contender err = %v, want ErrAlreadyReleased", contenderErr)
				}
				w.assertConservation(t, tenant, tc.sku, 1, 1)
			}
		})
	}
}

func (w *warehouse) testReleaseRetryAfterRecapture(t *testing.T, tenant uuid.UUID, actor1, actor2 stock.Actor) {
	ctx := t.Context()
	sku := "RECAPTURE-1"
	w.seed(t, tenant, sku, 1)
	var mu sync.Mutex
	denied := make(map[uuid.UUID]bool)
	auth := func(_ context.Context, _ idempotency.RowQuerier, _ stock.Actor, _ stock.Action, target stock.Reservation) error {
		mu.Lock()
		defer mu.Unlock()
		if target.ID != uuid.Nil() && denied[target.ID] {
			return stock.ErrForbidden
		}
		return nil
	}
	store := stock.Store{DB: w.rrApp, Authorize: auth}

	order1 := uuid.NewV7()
	h1, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: order1, SKU: sku, Quantity: 1, Key: uuid.NewV7()})
	if err != nil {
		t.Fatal(err)
	}
	relKey := uuid.NewV7()
	dec1, err := store.Release(ctx, actor1, stock.DecisionRequest{
		ReservationID: h1.ID, OrderID: order1, Key: relKey,
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-decl-1",
	})
	if err != nil || dec1.Outcome != stock.OutcomeReleased || dec1.Replayed {
		t.Fatalf("Release(H1) failed: dec=%+v err=%v", dec1, err)
	}
	w.assertConservation(t, tenant, sku, 1, 1)

	dec1Retry, err := store.Release(ctx, actor1, stock.DecisionRequest{
		ReservationID: h1.ID, OrderID: order1, Key: relKey,
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-decl-1",
	})
	if err != nil || !dec1Retry.Replayed {
		t.Fatalf("immediate Release(H1) retry failed: dec=%+v err=%v", dec1Retry, err)
	}
	for _, tc := range []struct {
		name string
		req  stock.DecisionRequest
	}{
		{
			"different_order_id",
			stock.DecisionRequest{ReservationID: h1.ID, OrderID: uuid.NewV7(), Key: relKey, Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-decl-1"},
		},
		{
			"different_reason",
			stock.DecisionRequest{ReservationID: h1.ID, OrderID: order1, Key: relKey, Reason: stock.ReasonPaymentCancelled, EvidenceRef: "pay-decl-1"},
		},
		{
			"different_evidence",
			stock.DecisionRequest{ReservationID: h1.ID, OrderID: order1, Key: relKey, Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-decl-other"},
		},
	} {
		if _, err := store.Release(ctx, actor1, tc.req); !errors.Is(err, idempotency.ErrMismatch) {
			t.Fatalf("Release(H1, relKey) %s = %v, want ErrMismatch", tc.name, err)
		}
	}
	w.assertConservation(t, tenant, sku, 1, 1)

	k2 := uuid.NewV7()
	if _, err := store.Release(ctx, actor1, stock.DecisionRequest{
		ReservationID: h1.ID, OrderID: order1, Key: k2,
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-decl-1",
	}); !errors.Is(err, stock.ErrAlreadyReleased) {
		t.Fatalf("Release(H1, K2) = %v, want ErrAlreadyReleased", err)
	}
	gotH1, err := store.Get(ctx, actor1, h1.ID)
	if err != nil || gotH1.State != stock.StateReleased || gotH1.Reason != stock.ReasonPaymentDeclined || gotH1.EvidenceRef != "pay-decl-1" || gotH1.DecidedAt == nil {
		t.Fatalf("Get(H1) after K2 = (res=%+v, err=%v)", gotH1, err)
	}
	w.assertConservation(t, tenant, sku, 1, 1)

	order2 := uuid.NewV7()
	h2, _, err := store.Reserve(ctx, actor2, stock.ReserveRequest{OrderID: order2, SKU: sku, Quantity: 1, Key: uuid.NewV7()})
	if err != nil {
		t.Fatal(err)
	}
	w.assertConservation(t, tenant, sku, 1, 0)

	late, err := store.Release(ctx, actor1, stock.DecisionRequest{
		ReservationID: h1.ID, OrderID: order1, Key: relKey,
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-decl-1",
	})
	if err != nil || !late.Replayed || late.ReservationID != h1.ID {
		t.Fatalf("late Release(H1, K1) after H2 failed: dec=%+v err=%v", late, err)
	}
	if _, err := store.Release(ctx, actor2, stock.DecisionRequest{
		ReservationID: h1.ID, OrderID: order1, Key: uuid.NewV7(),
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-decl-1",
	}); !errors.Is(err, stock.ErrAlreadyReleased) {
		t.Fatalf("late Release(H1, otherKey) after H2 = %v, want ErrAlreadyReleased", err)
	}
	w.assertConservation(t, tenant, sku, 1, 0)

	if _, err := store.Release(ctx, actor1, stock.DecisionRequest{
		ReservationID: h2.ID, OrderID: order2, Key: relKey,
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-decl-1",
	}); !errors.Is(err, idempotency.ErrMismatch) {
		t.Fatalf("reusing relKey on H2 = %v, want ErrMismatch", err)
	}

	mu.Lock()
	denied[h1.ID] = true
	mu.Unlock()
	if _, err := store.Release(ctx, actor1, stock.DecisionRequest{
		ReservationID: h2.ID, OrderID: order2, Key: relKey,
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-decl-1",
	}); !errors.Is(err, stock.ErrForbidden) {
		t.Fatalf("reusing relKey after revoking H1 = %v, want ErrForbidden before ErrMismatch", err)
	}
	mu.Lock()
	delete(denied, h1.ID)
	mu.Unlock()

	gotH2, err := store.Get(ctx, actor2, h2.ID)
	if err != nil || gotH2.State != stock.StateReserved {
		t.Fatalf("H2 unexpectedly changed: res=%+v err=%v", gotH2, err)
	}
	w.assertConservation(t, tenant, sku, 1, 0)

	dec2, err := store.Release(ctx, actor1, stock.DecisionRequest{
		ReservationID: h2.ID, OrderID: order2, Key: k2,
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-decl-2",
	})
	if err != nil || dec2.Replayed || dec2.ReservationID != h2.ID || dec2.Outcome != stock.OutcomeReleased {
		t.Fatalf("Release(H2, K2) = (dec=%+v, err=%v), want fresh release on H2", dec2, err)
	}
	w.assertConservation(t, tenant, sku, 1, 1)

	dec2Retry, err := store.Release(ctx, actor1, stock.DecisionRequest{
		ReservationID: h2.ID, OrderID: order2, Key: k2,
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-decl-2",
	})
	if err != nil || !dec2Retry.Replayed || dec2Retry.ReservationID != h2.ID {
		t.Fatalf("Release(H2, K2) replay = (dec=%+v, err=%v)", dec2Retry, err)
	}
	if _, err := store.Release(ctx, actor1, stock.DecisionRequest{
		ReservationID: h1.ID, OrderID: order1, Key: k2,
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-decl-1",
	}); !errors.Is(err, idempotency.ErrMismatch) {
		t.Fatalf("Release(H1, K2) after K2 bound to H2 = %v, want ErrMismatch", err)
	}
	gotH1After, err := store.Get(ctx, actor1, h1.ID)
	if err != nil || gotH1After.State != stock.StateReleased || gotH1After.EvidenceRef != "pay-decl-1" {
		t.Fatalf("H1 unexpectedly changed after H2 release: res=%+v err=%v", gotH1After, err)
	}
	gotH2After, err := store.Get(ctx, actor2, h2.ID)
	if err != nil || gotH2After.State != stock.StateReleased || gotH2After.EvidenceRef != "pay-decl-2" {
		t.Fatalf("H2 after release = (res=%+v, err=%v)", gotH2After, err)
	}
	w.assertConservation(t, tenant, sku, 1, 1)
}

func (w *warehouse) testReleaseVsReserveEPQ(t *testing.T, tenant uuid.UUID, actor1, actor2 stock.Actor) {
	ctx := t.Context()
	sku := "EPQ-2"
	w.seed(t, tenant, sku, 2)
	store := stock.Store{DB: w.rrApp, Authorize: allowAuthorizer}
	order1 := uuid.NewV7()
	h1, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: order1, SKU: sku, Quantity: 1, Key: uuid.NewV7()})
	if err != nil {
		t.Fatal(err)
	}

	var relErr error
	w.runWhileBlocked(t, func(tx pgx.Tx) {
		if _, changed, err := stock.ReserveTx(ctx, tx, actor2, stock.ReserveRequest{
			OrderID: uuid.NewV7(), SKU: sku, Quantity: 1, Key: uuid.NewV7(),
		}, allowAuthorizer); err != nil || !changed {
			t.Fatalf("ReserveTx failed: changed=%v err=%v", changed, err)
		}
	}, func() {
		_, relErr = store.Release(ctx, actor1, stock.DecisionRequest{
			ReservationID: h1.ID, OrderID: order1, Key: uuid.NewV7(),
			Reason: stock.ReasonCancelledBeforePayment, EvidenceRef: "cancel-epq",
		})
	}, nil, false)
	if relErr != nil {
		t.Fatalf("EPQ release failed: %v", relErr)
	}
	w.assertConservation(t, tenant, sku, 2, 1)
}

func (w *warehouse) testAfterHooksRollback(t *testing.T, tenant uuid.UUID, actor1 stock.Actor) {
	ctx := t.Context()
	sku := "HOOKS-1"
	w.seed(t, tenant, sku, 1)
	boom := errors.New("downstream enqueue failed")
	failReserve := stock.Store{
		DB:        w.app,
		Authorize: allowAuthorizer,
		AfterReserve: func(context.Context, pgx.Tx, stock.Reservation) error {
			return boom
		},
	}
	if _, _, err := failReserve.Reserve(ctx, actor1, stock.ReserveRequest{
		OrderID: uuid.NewV7(), SKU: sku, Quantity: 1, Key: uuid.NewV7(),
	}); err == nil {
		t.Fatal("expected error from failing AfterReserve")
	}
	w.assertConservation(t, tenant, sku, 1, 1)

	okStore := stock.Store{DB: w.app, Authorize: allowAuthorizer}
	orderID := uuid.NewV7()
	res, _, err := okStore.Reserve(ctx, actor1, stock.ReserveRequest{
		OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.NewV7(),
	})
	if err != nil {
		t.Fatal(err)
	}
	reader := oteltest.RecordMetrics(t)
	failDecision := stock.Store{
		DB:        w.app,
		Authorize: allowAuthorizer,
		AfterDecision: func(context.Context, pgx.Tx, stock.Decision) error {
			return boom
		},
	}
	if _, err := failDecision.Release(ctx, actor1, stock.DecisionRequest{
		ReservationID: res.ID, OrderID: orderID, Key: uuid.NewV7(),
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-hook",
	}); err == nil {
		t.Fatal("expected error from failing AfterDecision")
	}
	w.assertConservation(t, tenant, sku, 1, 0)
	if _, recorded := oteltest.CollectMetrics(t, reader)["idempotency_outcomes_total"]; recorded {
		t.Fatal("rolled-back decision reported an idempotency outcome")
	}
}

func (w *warehouse) testReadOnlyDecisionReplay(t *testing.T, tenant uuid.UUID, actor1 stock.Actor) {
	ctx := t.Context()
	sku := "RO-DECISION"
	w.seed(t, tenant, sku, 2)
	trace := &sqlTrace{}
	cfg := w.app.Config()
	cfg.ConnConfig.Tracer = trace
	tracedPool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracedPool.Close)
	warmPool(t, ctx, tracedPool, 1)

	store := stock.Store{DB: tracedPool, Authorize: allowAuthorizer}
	order1, order2 := uuid.NewV7(), uuid.NewV7()
	h1, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: order1, SKU: sku, Quantity: 1, Key: uuid.NewV7()})
	if err != nil {
		t.Fatal(err)
	}
	h2, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: order2, SKU: sku, Quantity: 1, Key: uuid.NewV7()})
	if err != nil {
		t.Fatal(err)
	}
	confirmReq := stock.DecisionRequest{
		ReservationID: h1.ID, OrderID: order1, Key: uuid.NewV7(),
		Reason: stock.ReasonPaymentSettled, EvidenceRef: "ro-cfm-1",
	}
	confirmed, err := store.Confirm(ctx, actor1, confirmReq)
	if err != nil || confirmed.Replayed {
		t.Fatalf("Confirm setup failed: dec=%+v err=%v", confirmed, err)
	}
	releaseReq := stock.DecisionRequest{
		ReservationID: h2.ID, OrderID: order2, Key: uuid.NewV7(),
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "ro-rel-1",
	}
	released, err := store.Release(ctx, actor1, releaseReq)
	if err != nil || released.Replayed {
		t.Fatalf("Release setup failed: dec=%+v err=%v", released, err)
	}

	restore := `GRANT INSERT (tenant_id, reservation_id, principal_id, request_key, outcome, reason, evidence_ref) ON app.stock_reservation_decision TO inventory_app;
		GRANT UPDATE (available) ON app.stock_item TO inventory_app`
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_, _ = w.admin.Exec(cleanCtx, restore)
	})
	if _, err := w.admin.Exec(ctx, `REVOKE INSERT ON app.stock_reservation_decision FROM inventory_app;
		REVOKE UPDATE (available) ON app.stock_item FROM inventory_app`); err != nil {
		t.Fatal(err)
	}

	assertReadOnlySQL := func(label string, sqls []string) {
		t.Helper()
		if len(sqls) == 0 {
			t.Fatalf("%s ran no queries", label)
		}
		for _, q := range sqls {
			low := strings.ToLower(q)
			if strings.Contains(low, "begin") || strings.Contains(low, "set local") ||
				strings.Contains(low, "insert ") || strings.Contains(low, "update ") ||
				strings.Contains(low, "rollback") || strings.Contains(low, "commit") {
				t.Fatalf("%s opened write transaction or DML: %q", label, q)
			}
		}
	}

	trace.reset()
	replayConfirm, err := store.Confirm(ctx, actor1, confirmReq)
	if err != nil || !replayConfirm.Replayed || !replayConfirm.DecidedAt.Equal(confirmed.DecidedAt) ||
		replayConfirm.Outcome != stock.OutcomeConfirmed || replayConfirm.Reason != stock.ReasonPaymentSettled ||
		replayConfirm.EvidenceRef != "ro-cfm-1" {
		t.Fatalf("read-only Confirm replay = (%+v, %v)", replayConfirm, err)
	}
	assertReadOnlySQL("Confirm replay", trace.snapshot())

	trace.reset()
	replayRelease, err := store.Release(ctx, actor1, releaseReq)
	if err != nil || !replayRelease.Replayed || !replayRelease.DecidedAt.Equal(released.DecidedAt) ||
		replayRelease.Outcome != stock.OutcomeReleased || replayRelease.Reason != stock.ReasonPaymentDeclined ||
		replayRelease.EvidenceRef != "ro-rel-1" {
		t.Fatalf("read-only Release replay = (%+v, %v)", replayRelease, err)
	}
	assertReadOnlySQL("Release replay", trace.snapshot())

	trace.reset()
	if _, err := store.Confirm(ctx, actor1, stock.DecisionRequest{
		ReservationID: h1.ID, OrderID: order1, Key: uuid.NewV7(),
		Reason: stock.ReasonPaymentSettled, EvidenceRef: "ro-cfm-2",
	}); !errors.Is(err, stock.ErrAlreadyConfirmed) {
		t.Fatalf("read-only Confirm second key = %v, want ErrAlreadyConfirmed", err)
	}
	assertReadOnlySQL("Confirm conflict pre-lookup", trace.snapshot())

	if _, err := w.admin.Exec(ctx, restore); err != nil {
		t.Fatal(err)
	}
	w.assertConservation(t, tenant, sku, 2, 1)
}

func (w *warehouse) testInventoryHTTPWorkflow(t *testing.T) {
	ctx := t.Context()
	tenant := uuid.NewV7()
	otherTenant := uuid.NewV7()
	owner := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}
	peer := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}
	unprivileged := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}
	readDenied := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}
	outsider := stock.Actor{TenantID: otherTenant, PrincipalID: uuid.NewV7()}
	w.seed(t, tenant, "HTTP-1", 1)

	var (
		mu             sync.Mutex
		ownersByRes    = make(map[uuid.UUID]uuid.UUID)
		observedStates []stock.Reservation
		revokeOwnerRes = make(map[uuid.UUID]bool)
	)
	auth := func(_ context.Context, _ idempotency.RowQuerier, actor stock.Actor, action stock.Action, target stock.Reservation) error {
		if actor.PrincipalID == unprivileged.PrincipalID {
			return stock.ErrForbidden
		}
		if actor.PrincipalID == readDenied.PrincipalID && action == stock.ActionRead {
			return stock.ErrForbidden
		}
		if target.ID == uuid.Nil() {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		observedStates = append(observedStates, target)
		if revokeOwnerRes[target.ID] {
			return stock.ErrForbidden
		}
		if resOwner, ok := ownersByRes[target.ID]; ok && resOwner != actor.PrincipalID {
			return stock.ErrForbidden
		}
		return nil
	}

	store := stock.Store{DB: w.rrApp, Authorize: auth}
	mux := http.NewServeMux()
	actors := map[string]stock.Actor{
		"owner": owner, "peer": peer, "unpriv": unprivileged, "noread": readDenied, "outsider": outsider,
	}
	handler.Register(mux, store, 4096, func(r *http.Request) (stock.Actor, bool) {
		a, ok := actors[r.Header.Get("X-Test-Actor")]
		return a, ok
	})

	call := func(method, path, who, key, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if who != "" {
			req.Header.Set("X-Test-Actor", who)
		}
		if key != "" {
			req.Header.Set("Idempotency-Key", `"`+key+`"`)
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s missing Cache-Control: no-store", method, path)
		}
		return rec
	}

	order1 := uuid.NewV7().String()
	resKey := uuid.NewV7().String()
	resW := call(http.MethodPost, "/v1/reservations", "owner", resKey, `{"orderId":"`+order1+`","sku":"HTTP-1","quantity":1}`)
	if resW.Code != http.StatusCreated {
		t.Fatalf("reserve = %d body=%s, want 201", resW.Code, resW.Body.String())
	}
	var created stock.Reservation
	if err := json.Unmarshal(resW.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if resW.Header().Get("Location") != "/v1/reservations/"+created.ID.String() || created.State != stock.StateReserved {
		t.Fatalf("unexpected reserve response: location=%q res=%+v", resW.Header().Get("Location"), created)
	}
	mu.Lock()
	ownersByRes[created.ID] = owner.PrincipalID
	mu.Unlock()

	if loserW := call(http.MethodPost, "/v1/reservations", "peer", uuid.NewV7().String(),
		`{"orderId":"`+uuid.NewV7().String()+`","sku":"HTTP-1","quantity":1}`); loserW.Code != http.StatusConflict {
		t.Fatalf("loser reserve = %d, want 409", loserW.Code)
	}
	if unauthW := call(http.MethodGet, "/v1/reservations/"+created.ID.String(), "", "", ""); unauthW.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET = %d, want 401", unauthW.Code)
	}
	if noReadW := call(http.MethodGet, "/v1/reservations/"+created.ID.String(), "noread", "", ""); noReadW.Code != http.StatusForbidden {
		t.Fatalf("missing-read-scope GET = %d, want 403", noReadW.Code)
	}
	if outsiderW := call(http.MethodGet, "/v1/reservations/"+created.ID.String(), "outsider", "", ""); outsiderW.Code != http.StatusNotFound {
		t.Fatalf("outsider GET = %d, want 404", outsiderW.Code)
	}

	missingID := uuid.NewV7()
	for _, targetID := range []uuid.UUID{created.ID, missingID} {
		for _, tc := range []struct {
			method, path, body string
		}{
			{http.MethodGet, "/v1/reservations/" + targetID.String(), ""},
			{
				http.MethodPost, "/v1/reservations/" + targetID.String() + "/confirm",
				`{"orderId":"` + uuid.NewV7().String() + `","reason":"payment_settled","evidenceRef":"probe"}`,
			},
			{
				http.MethodPost, "/v1/reservations/" + targetID.String() + "/release",
				`{"orderId":"` + uuid.NewV7().String() + `","reason":"payment_declined","evidenceRef":"probe"}`,
			},
		} {
			key := ""
			if tc.method == http.MethodPost {
				key = uuid.NewV7().String()
			}
			if peerW := call(tc.method, tc.path, "peer", key, tc.body); peerW.Code != http.StatusNotFound {
				t.Fatalf("peer %s %s = %d, want 404 (existence oracle!)", tc.method, tc.path, peerW.Code)
			}
			unprivKey := ""
			if tc.method == http.MethodPost {
				unprivKey = uuid.NewV7().String()
			}
			if unprivW := call(tc.method, tc.path, "unpriv", unprivKey, tc.body); unprivW.Code != http.StatusForbidden {
				t.Fatalf("unprivileged %s %s = %d, want 403", tc.method, tc.path, unprivW.Code)
			}
		}
	}

	wrongOrder := uuid.NewV7().String()
	for _, action := range []struct{ path, reason string }{
		{"/v1/reservations/" + created.ID.String() + "/confirm", "payment_settled"},
		{"/v1/reservations/" + created.ID.String() + "/release", "payment_declined"},
	} {
		if wWrong := call(http.MethodPost, action.path, "owner", uuid.NewV7().String(),
			`{"orderId":"`+wrongOrder+`","reason":"`+action.reason+`","evidenceRef":"wrong-order"}`); wWrong.Code != http.StatusNotFound {
			t.Fatalf("wrong orderId on %s = %d, want 404", action.path, wWrong.Code)
		}
	}

	confirmKey := uuid.NewV7().String()
	if confirmW := call(http.MethodPost, "/v1/reservations/"+created.ID.String()+"/confirm", "owner", confirmKey,
		`{"orderId":"`+order1+`","reason":"payment_settled","evidenceRef":"pay-http-1"}`); confirmW.Code != http.StatusOK {
		t.Fatalf("confirm = %d body=%s, want 200", confirmW.Code, confirmW.Body.String())
	}

	mu.Lock()
	observedStates = nil
	mu.Unlock()

	if replayConfirmW := call(http.MethodPost, "/v1/reservations/"+created.ID.String()+"/confirm", "owner", confirmKey,
		`{"orderId":"`+order1+`","reason":"payment_settled","evidenceRef":"pay-http-1"}`); replayConfirmW.Code != http.StatusOK {
		t.Fatalf("confirm original-key replay = %d body=%s, want 200", replayConfirmW.Code, replayConfirmW.Body.String())
	}
	if secondKeyConfirmW := call(http.MethodPost, "/v1/reservations/"+created.ID.String()+"/confirm", "owner", uuid.NewV7().String(),
		`{"orderId":"`+order1+`","reason":"payment_settled","evidenceRef":"pay-http-1"}`); secondKeyConfirmW.Code != http.StatusConflict {
		t.Fatalf("confirm second key = %d body=%s, want 409", secondKeyConfirmW.Code, secondKeyConfirmW.Body.String())
	}
	if lateReleaseW := call(http.MethodPost, "/v1/reservations/"+created.ID.String()+"/release", "owner", uuid.NewV7().String(),
		`{"orderId":"`+order1+`","reason":"payment_declined","evidenceRef":"pay-http-1"}`); lateReleaseW.Code != http.StatusConflict {
		t.Fatalf("late release = %d, want 409", lateReleaseW.Code)
	}

	mu.Lock()
	seen := slices.Clone(observedStates)
	mu.Unlock()
	if len(seen) < 3 {
		t.Fatalf("expected Authorizer to inspect closed target on replay/conflict/late-release, saw %d", len(seen))
	}
	for _, s := range seen {
		if s.State != stock.StateConfirmed || s.Reason != stock.ReasonPaymentSettled || s.EvidenceRef != "pay-http-1" || s.DecidedAt == nil {
			t.Fatalf("Authorizer received stale/incomplete state: %+v", s)
		}
	}

	getW := call(http.MethodGet, "/v1/reservations/"+created.ID.String(), "owner", "", "")
	if getW.Code != http.StatusOK {
		t.Fatalf("GET confirmed = %d, want 200", getW.Code)
	}
	var loaded stock.Reservation
	if err := json.Unmarshal(getW.Body.Bytes(), &loaded); err != nil {
		t.Fatal(err)
	}
	if loaded.State != stock.StateConfirmed || loaded.EvidenceRef != "pay-http-1" {
		t.Fatalf("unexpected loaded reservation: %+v", loaded)
	}

	if mismatchW := call(http.MethodPost, "/v1/reservations", "owner", resKey,
		`{"orderId":"`+order1+`","sku":"HTTP-1","quantity":2}`); mismatchW.Code != http.StatusUnprocessableEntity {
		t.Fatalf("HTTP reserve mismatch = %d, want 422", mismatchW.Code)
	}

	mu.Lock()
	revokeOwnerRes[created.ID] = true
	mu.Unlock()
	if revokedW := call(http.MethodPost, "/v1/reservations", "owner", resKey,
		`{"orderId":"`+order1+`","sku":"HTTP-1","quantity":2}`); revokedW.Code != http.StatusForbidden {
		t.Fatalf("HTTP revoked replay = %d, want 403 before 422", revokedW.Code)
	}
	mu.Lock()
	delete(revokeOwnerRes, created.ID)
	mu.Unlock()

	w.assertConservation(t, tenant, "HTTP-1", 1, 0)

	t.Run("hook_no_rows_maps_to_500_not_404", func(t *testing.T) {
		subCtx := t.Context()
		w.seed(t, tenant, "HOOK-500", 1)
		serveBad := mountStore(t, stock.Store{
			DB:        w.app,
			Authorize: allowAuthorizer,
			AfterReserve: func(context.Context, pgx.Tx, stock.Reservation) error {
				return pgx.ErrNoRows
			},
		}, owner)
		req := httptest.NewRequestWithContext(subCtx, http.MethodPost, "/v1/reservations",
			strings.NewReader(`{"orderId":"`+uuid.NewV7().String()+`","sku":"HOOK-500","quantity":1}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+uuid.NewV7().String()+`"`)
		rec := httptest.NewRecorder()
		serveBad(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("hook returning pgx.ErrNoRows gave HTTP %d body=%s, want 500", rec.Code, rec.Body.String())
		}
		w.assertConservation(t, tenant, "HOOK-500", 1, 1)
	})
}
