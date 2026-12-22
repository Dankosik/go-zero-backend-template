//go:build integration

package handler_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/examples/messaging/orders/integration/buyer"
	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/examples/messaging/orders/internal/expiryworker"
	"example.com/backend/examples/messaging/orders/internal/handler"
	"example.com/backend/examples/messaging/orders/internal/jobregistry"
	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/examples/messaging/orders/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/pgtest"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/zeromicro/go-zero/core/logx/logtest"
	"github.com/zeromicro/go-zero/rest"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func cancelDraft(ctx context.Context, serve http.HandlerFunc, draftID string, expectedRevision int64, idemKey string) *httptest.ResponseRecorder {
	payload := fmt.Sprintf(`{"expectedRevision":%d}`, expectedRevision)
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/drafts/"+draftID+"/cancel", strings.NewReader(payload))
	r.Header.Set("Authorization", "Bearer fixture-buyer")
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", idemKey)
	w := httptest.NewRecorder()
	serve(w, r)
	return w
}

func mountWithConfig(t *testing.T, cfg postgres.Config, target string, authorize func(*http.Request) handler.Buyer) (*svc.ServiceContext, http.HandlerFunc) {
	t.Helper()
	config := local.Config{ListenOn: "127.0.0.1:8080", Profile: "local", MaxConcurrent: 32, MaxBytes: 4096, TimeoutMillis: 1800}
	service, err := svc.New(config, local.Peer{Target: target, TimeoutMillis: 400}, cfg)
	check(t, err)
	t.Cleanup(func() { check(t, service.Close()) })
	server, err := web.New("orders", config, service.Ready)
	check(t, err)
	handler.Register(server.Routes, service.Drafts, config.MaxBytes, authorize)
	router, err := rest.NewServerless(server.Routes)
	check(t, err)
	return service, router.Serve
}

func awaitSQL(t *testing.T, db *pgx.Conn, sql string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for {
		var ok bool
		err := db.QueryRow(ctx, sql, args...).Scan(&ok)
		if ctx.Err() != nil {
			t.Fatalf("condition timed out: %s", sql)
		}
		check(t, err)
		if ok {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func assertSQLTrue(t *testing.T, db *pgx.Conn, sql string, args ...any) {
	t.Helper()
	var ok bool
	check(t, db.QueryRow(t.Context(), sql, args...).Scan(&ok))
	if !ok {
		t.Fatalf("condition failed: %s", sql)
	}
}

func installTransitionCounter(t *testing.T, db *pgx.Conn) {
	t.Helper()
	_, err := db.Exec(t.Context(), `CREATE SEQUENCE app.draft_transitions;
		GRANT USAGE ON SEQUENCE app.draft_transitions TO orders_app, orders_worker;
		CREATE FUNCTION app.count_transition() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.status IS DISTINCT FROM OLD.status OR NEW.revision IS DISTINCT FROM OLD.revision THEN
				PERFORM nextval('app.draft_transitions');
			END IF;
			RETURN NEW;
		END;
		$$;
		CREATE TRIGGER count_transition AFTER UPDATE ON app.order_draft
			FOR EACH ROW EXECUTE FUNCTION app.count_transition()`)
	check(t, err)
}

func transitionCount(t *testing.T, db *pgx.Conn) int64 {
	t.Helper()
	var n int64
	var called bool
	check(t, db.QueryRow(t.Context(), `SELECT last_value, is_called FROM app.draft_transitions`).Scan(&n, &called))
	if !called {
		return 0
	}
	return n
}

func startExpiryWorker(t *testing.T, cluster *pgtest.Cluster) func() {
	return startExpiryWorkerWith(t, cluster, nil)
}

func startExpiryWorkerWith(t *testing.T, cluster *pgtest.Cluster, wrap func(*expiryworker.Worker) river.Worker[expiry.DraftExpiryCheck]) func() {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	pool, err := postgres.NewWorkerPool(ctx, "orders", cluster.Config("orders_worker"))
	cancel()
	check(t, err)
	base := &expiryworker.Worker{Pool: pool}
	var worker river.Worker[expiry.DraftExpiryCheck] = base
	if wrap != nil {
		worker = wrap(base)
	}
	r := jobregistry.Local(worker)
	runCtx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- jobs.Run(runCtx, pool, r) }()
	stopped := false
	finish := func() {
		if stopped {
			return
		}
		stopped = true
		stop()
		check(t, <-done)
		pool.Close()
	}
	t.Cleanup(finish)
	return finish
}

func installCommitBarrier(t *testing.T, db *pgx.Conn, lockID int64, status string) func() {
	t.Helper()
	ctx := t.Context()
	_, err := db.Exec(ctx, fmt.Sprintf(`SELECT pg_advisory_lock(%d);
		CREATE FUNCTION app.hold_transition_%d() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM set_config('lock_timeout','5s',true);
			PERFORM set_config('statement_timeout','5s',true);
			PERFORM pg_advisory_xact_lock(%d);
			RETURN NEW;
		END;
		$$;
		CREATE CONSTRAINT TRIGGER hold_transition_%d AFTER UPDATE ON app.order_draft
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.status='%s')
			EXECUTE FUNCTION app.hold_transition_%d()`, lockID, lockID, lockID, lockID, status, lockID))
	check(t, err)
	released := false
	release := func() {
		if released {
			return
		}
		released = true
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanCancel()
		var unlocked bool
		if err := db.QueryRow(cleanCtx, fmt.Sprintf(`SELECT pg_advisory_unlock(%d)`, lockID)).Scan(&unlocked); err != nil || !unlocked {
			t.Errorf("unlock barrier %d: unlocked=%v err=%v", lockID, unlocked, err)
		}
		if _, err := db.Exec(cleanCtx, fmt.Sprintf(`DROP TRIGGER IF EXISTS hold_transition_%d ON app.order_draft;
			DROP FUNCTION IF EXISTS app.hold_transition_%d()`, lockID, lockID)); err != nil {
			t.Errorf("drop barrier %d: %v", lockID, err)
		}
	}
	t.Cleanup(release)
	return release
}

func TestDraftCancelTransition(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../..", "orders", "app,worker")
	observer, err := pgx.Connect(t.Context(), cluster.AdminDSN("orders"))
	check(t, err)
	defer observer.Close(t.Context())
	installTransitionCounter(t, observer)
	_, target := serveCatalog(t)

	reset := func(t *testing.T) {
		t.Helper()
		_, err := observer.Exec(t.Context(), `TRUNCATE app.order_draft, app.draft_request, app.request_receipt, app.river_job, app.river_leader CASCADE;
			SELECT setval('app.draft_transitions', 1, false)`)
		check(t, err)
	}

	createDraft := func(t *testing.T, serve http.HandlerFunc) repository.Response {
		t.Helper()
		w := post(t.Context(), serve, body, `"`+uuid.NewString()+`"`)
		if w.Code != http.StatusCreated {
			t.Fatalf("create draft returned %d %s", w.Code, w.Body.String())
		}
		var created repository.Response
		check(t, json.Unmarshal(w.Body.Bytes(), &created))
		return created
	}

	t.Run("user_wins_lost_commit_and_parallel_retry", func(t *testing.T) {
		reset(t)
		gate := cluster.Gate(t, "orders_app")
		defer gate.Drop()
		_, replicaA := mountWithConfig(t, gate.Config, target, buyer.Access(""))
		_, replicaB := mountWithConfig(t, cluster.Config("orders_app"), target, buyer.Access(""))

		draft := createDraft(t, replicaB)
		_, err := observer.Exec(t.Context(), `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE kind='order_draft_expiry_v1'`)
		check(t, err)
		claimed, resume := make(chan struct{}), make(chan struct{})
		stopWorker := startExpiryWorkerWith(t, cluster, func(base *expiryworker.Worker) river.Worker[expiry.DraftExpiryCheck] {
			return river.WorkFunc(func(ctx context.Context, job *river.Job[expiry.DraftExpiryCheck]) error {
				if job.Attempt == 1 {
					close(claimed)
					select {
					case <-resume:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return base.Work(ctx, job)
			})
		})
		select {
		case <-claimed:
		case <-time.After(10 * time.Second):
			t.Fatal("expiry job was not claimed before race")
		}
		_, err = observer.Exec(t.Context(), `UPDATE app.order_draft SET expires_at=now()+interval '300 milliseconds' WHERE draft_id=$1`, draft.DraftID)
		check(t, err)
		release := installCommitBarrier(t, observer, 931, "cancelled")

		cancelKey := `"` + uuid.NewString() + `"`
		resA := make(chan *httptest.ResponseRecorder, 1)
		go func() { resA <- cancelDraft(t.Context(), replicaA, draft.DraftID, 1, cancelKey) }()

		awaitSQL(t, observer, `SELECT EXISTS (
			SELECT FROM pg_stat_activity
			WHERE usename='orders_app' AND lower(query)='commit'
			  AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
		)`)
		var winnerPID int32
		check(t, observer.QueryRow(t.Context(), `SELECT pid FROM pg_stat_activity
			WHERE usename='orders_app' AND lower(query)='commit'
			  AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`).Scan(&winnerPID))

		awaitSQL(t, observer, `SELECT expires_at<=now() FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
		close(resume)

		resB := make(chan *httptest.ResponseRecorder, 1)
		go func() { resB <- cancelDraft(t.Context(), replicaB, draft.DraftID, 1, cancelKey) }()

		awaitSQL(t, observer, `SELECT EXISTS (
			SELECT FROM pg_stat_activity WHERE usename='orders_worker' AND $1=ANY(pg_blocking_pids(pid))
		) AND EXISTS (
			SELECT FROM pg_stat_activity WHERE usename='orders_app' AND pid<>$1 AND $1=ANY(pg_blocking_pids(pid))
		)`, winnerPID)

		gate.Hold()
		release()
		gate.Wait(t)

		assertSQLTrue(t, observer, `SELECT status='cancelled' AND revision=2 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
		assertSQLTrue(t, observer, `SELECT count(*)=1 FROM app.request_receipt WHERE operation='cancel_draft'`)
		if got := transitionCount(t, observer); got != 1 {
			t.Fatalf("expected 1 transition before drop, got %d", got)
		}

		gate.Drop()
		gotA := <-resA
		problem(t, gotA, http.StatusInternalServerError, "outcome_unknown")
		if strings.Contains(gotA.Body.String(), draft.DraftID) || strings.Contains(gotA.Body.String(), "cancelled") {
			t.Fatalf("outcome_unknown disclosed provisional state: %s", gotA.Body.String())
		}

		gotB := <-resB
		if gotB.Code != http.StatusOK {
			t.Fatalf("parallel retry on replica B got %d %s", gotB.Code, gotB.Body.String())
		}
		var canceled repository.CancelResponse
		check(t, json.Unmarshal(gotB.Body.Bytes(), &canceled))
		if canceled != (repository.CancelResponse{DraftID: draft.DraftID, Status: "cancelled", Revision: 2}) {
			t.Fatalf("unexpected cancel response %+v", canceled)
		}

		awaitSQL(t, observer, `SELECT state='completed' AND attempt=1 FROM app.river_job WHERE kind='order_draft_expiry_v1'`)
		stopWorker()
		assertSQLTrue(t, observer, `SELECT status='cancelled' AND revision=2 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
		assertSQLTrue(t, observer, `SELECT count(*)=1 FROM app.request_receipt WHERE operation='cancel_draft'`)
		if got := transitionCount(t, observer); got != 1 {
			t.Fatalf("expected exactly 1 transition after worker settled, got %d", got)
		}

		replay := cancelDraft(t.Context(), replicaB, draft.DraftID, 1, cancelKey)
		if replay.Code != http.StatusOK || !bytes.Equal(replay.Body.Bytes(), gotB.Body.Bytes()) {
			t.Fatalf("subsequent replay got %d %s", replay.Code, replay.Body.String())
		}
		problem(t, cancelDraft(t.Context(), replicaB, draft.DraftID, 1, `"`+uuid.NewString()+`"`), http.StatusConflict, "version_conflict")
		problem(t, cancelDraft(t.Context(), replicaB, draft.DraftID, 2, `"`+uuid.NewString()+`"`), http.StatusConflict, "version_conflict")
		assertSQLTrue(t, observer, `SELECT count(*)=1 FROM app.request_receipt WHERE operation='cancel_draft'`)
		if got := transitionCount(t, observer); got != 1 {
			t.Fatalf("expected transitions to stay 1, got %d", got)
		}
	})

	t.Run("worker_wins_against_cancel", func(t *testing.T) {
		reset(t)
		_, replica := mountWithConfig(t, cluster.Config("orders_app"), target, buyer.Access(""))
		draft := createDraft(t, replica)
		_, err := observer.Exec(t.Context(), `UPDATE app.order_draft SET expires_at=now()-interval '1 second' WHERE draft_id=$1`, draft.DraftID)
		check(t, err)
		_, err = observer.Exec(t.Context(), `UPDATE app.river_job SET scheduled_at=now()-interval '1 second' WHERE kind='order_draft_expiry_v1'`)
		check(t, err)

		release := installCommitBarrier(t, observer, 932, "expired")
		stopWorker := startExpiryWorker(t, cluster)

		awaitSQL(t, observer, `SELECT EXISTS (
			SELECT FROM pg_stat_activity
			WHERE usename='orders_worker' AND lower(query)='commit'
			  AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
		)`)
		var workerPID int32
		check(t, observer.QueryRow(t.Context(), `SELECT pid FROM pg_stat_activity
			WHERE usename='orders_worker' AND lower(query)='commit'
			  AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`).Scan(&workerPID))

		cancelKey := `"` + uuid.NewString() + `"`
		res := make(chan *httptest.ResponseRecorder, 1)
		go func() { res <- cancelDraft(t.Context(), replica, draft.DraftID, 1, cancelKey) }()

		awaitSQL(t, observer, `SELECT EXISTS (
			SELECT FROM pg_stat_activity WHERE usename='orders_app' AND $1=ANY(pg_blocking_pids(pid))
		)`, workerPID)

		release()
		problem(t, <-res, http.StatusConflict, "conflict")
		awaitSQL(t, observer, `SELECT state='completed' AND attempt=1 FROM app.river_job WHERE kind='order_draft_expiry_v1'`)
		stopWorker()

		problem(t, cancelDraft(t.Context(), replica, draft.DraftID, 1, cancelKey), http.StatusConflict, "conflict")
		assertSQLTrue(t, observer, `SELECT status='expired' AND revision=2 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
		assertSQLTrue(t, observer, `SELECT NOT EXISTS(SELECT FROM app.request_receipt WHERE operation='cancel_draft')`)
		if got := transitionCount(t, observer); got != 1 {
			t.Fatalf("expected 1 transition when worker won, got %d", got)
		}
	})

	t.Run("deadline_boundary_after_lock_wait_and_blocker_rollback", func(t *testing.T) {
		reset(t)
		_, replica := mountWithConfig(t, cluster.Config("orders_app"), target, buyer.Access(""))
		draft := createDraft(t, replica)

		blocker, err := pgx.Connect(t.Context(), cluster.AdminDSN("orders"))
		check(t, err)
		defer blocker.Close(t.Context())
		_, err = observer.Exec(t.Context(), `UPDATE app.order_draft SET expires_at=now()+interval '300 milliseconds' WHERE draft_id=$1`, draft.DraftID)
		check(t, err)
		tx, err := blocker.Begin(t.Context())
		check(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()
		var locked string
		check(t, tx.QueryRow(t.Context(), `SELECT draft_id::text FROM app.order_draft WHERE draft_id=$1 FOR UPDATE`, draft.DraftID).Scan(&locked))
		var blockerPID int32
		check(t, tx.QueryRow(t.Context(), `SELECT pg_backend_pid()`).Scan(&blockerPID))

		res := make(chan *httptest.ResponseRecorder, 1)
		go func() { res <- cancelDraft(t.Context(), replica, draft.DraftID, 1, `"`+uuid.NewString()+`"`) }()

		awaitSQL(t, observer, `SELECT EXISTS (
			SELECT FROM pg_stat_activity WHERE usename='orders_app' AND $1=ANY(pg_blocking_pids(pid))
		)`, blockerPID)
		assertSQLTrue(t, observer, `SELECT a.xact_start < d.expires_at
			FROM pg_stat_activity a, app.order_draft d
			WHERE a.usename='orders_app' AND $1=ANY(pg_blocking_pids(a.pid)) AND d.draft_id=$2`, blockerPID, draft.DraftID)
		awaitSQL(t, observer, `SELECT clock_timestamp()>=expires_at FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
		check(t, tx.Rollback(t.Context()))

		problem(t, <-res, http.StatusConflict, "conflict")
		assertSQLTrue(t, observer, `SELECT status='draft' AND revision=1 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
		assertSQLTrue(t, observer, `SELECT NOT EXISTS(SELECT FROM app.request_receipt WHERE operation='cancel_draft')`)
		if got := transitionCount(t, observer); got != 0 {
			t.Fatalf("expected 0 transitions after deadline elapsed during lock wait, got %d", got)
		}
	})

	t.Run("late_expiry_worker_overdue_draft", func(t *testing.T) {
		reset(t)
		_, replica := mountWithConfig(t, cluster.Config("orders_app"), target, buyer.Access(""))
		draft := createDraft(t, replica)
		_, err := observer.Exec(t.Context(), `UPDATE app.order_draft SET expires_at=now()-interval '1 minute' WHERE draft_id=$1`, draft.DraftID)
		check(t, err)

		problem(t, cancelDraft(t.Context(), replica, draft.DraftID, 1, `"`+uuid.NewString()+`"`), http.StatusConflict, "conflict")
		assertSQLTrue(t, observer, `SELECT status='draft' AND revision=1 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
		assertSQLTrue(t, observer, `SELECT NOT EXISTS(SELECT FROM app.request_receipt WHERE operation='cancel_draft')`)
		if got := transitionCount(t, observer); got != 0 {
			t.Fatalf("expected 0 transitions before overdue worker ran, got %d", got)
		}

		_, err = observer.Exec(t.Context(), `UPDATE app.river_job SET scheduled_at=now() WHERE kind='order_draft_expiry_v1'`)
		check(t, err)
		stopWorker := startExpiryWorker(t, cluster)
		awaitSQL(t, observer, `SELECT state='completed' FROM app.river_job WHERE kind='order_draft_expiry_v1'`)
		stopWorker()
		assertSQLTrue(t, observer, `SELECT status='expired' AND revision=2 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
		if got := transitionCount(t, observer); got != 1 {
			t.Fatalf("expected 1 transition from overdue worker, got %d", got)
		}
	})

	t.Run("stale_revision_worker", func(t *testing.T) {
		reset(t)
		_, replica := mountWithConfig(t, cluster.Config("orders_app"), target, buyer.Access(""))
		draft := createDraft(t, replica)

		got := cancelDraft(t.Context(), replica, draft.DraftID, 1, `"`+uuid.NewString()+`"`)
		if got.Code != http.StatusOK {
			t.Fatalf("cancel returned %d %s", got.Code, got.Body.String())
		}
		_, err := observer.Exec(t.Context(), `UPDATE app.river_job SET scheduled_at=now() WHERE kind='order_draft_expiry_v1'`)
		check(t, err)
		stopWorker := startExpiryWorker(t, cluster)
		awaitSQL(t, observer, `SELECT state='completed' AND attempt=1 FROM app.river_job WHERE kind='order_draft_expiry_v1'`)
		stopWorker()

		assertSQLTrue(t, observer, `SELECT status='cancelled' AND revision=2 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
		if got := transitionCount(t, observer); got != 1 {
			t.Fatalf("stale worker changed transition count to %d", got)
		}
		var args expiry.DraftExpiryCheck
		check(t, observer.QueryRow(t.Context(), `SELECT args FROM app.river_job WHERE kind='order_draft_expiry_v1'`).Scan(&args))
		if args.Revision != 1 {
			t.Fatalf("unexpected expiry job revision %d", args.Revision)
		}
	})

	t.Run("mismatch_revocation_historical_replay_readiness_and_lock_timeout", func(t *testing.T) {
		reset(t)
		otherProduct := uuid.New()
		var allowProduct1, allowProduct2 atomic.Bool
		allowProduct1.Store(true)
		allowProduct2.Store(false)
		auth := func(r *http.Request) handler.Buyer {
			b := buyer.Access("")(r)
			b.CanOrder = func(id uuid.UUID) bool {
				switch id.String() {
				case product:
					return allowProduct1.Load()
				case otherProduct.String():
					return allowProduct2.Load()
				default:
					return false
				}
			}
			return b
		}
		service, replica := mountWithConfig(t, cluster.Config("orders_app"), target, auth)

		draftA := createDraft(t, replica)
		draftB := createDraft(t, replica)
		foreignID := uuid.NewString()
		otherProductDraftID := uuid.NewString()
		_, err := observer.Exec(t.Context(), `INSERT INTO app.order_draft
			(tenant_id, draft_id, principal_id, product_id, quantity, amount_minor, currency, offer_revision, expires_at)
			VALUES
			('10000000-0000-4000-8000-000000000001', $1, $2, $3, 1, 100, 'USD', 7, now()+interval '30 minutes'),
			('10000000-0000-4000-8000-000000000001', $4, '20000000-0000-4000-8000-000000000001', $5, 1, 100, 'USD', 7, now()+interval '30 minutes')`,
			foreignID, uuid.NewString(), product, otherProductDraftID, otherProduct.String())
		check(t, err)

		cancelKey := `"` + uuid.NewString() + `"`
		problem(t, cancelDraft(t.Context(), replica, uuid.NewString(), 1, `"`+uuid.NewString()+`"`), http.StatusNotFound, "not_found")
		problem(t, cancelDraft(t.Context(), replica, foreignID, 1, `"`+uuid.NewString()+`"`), http.StatusNotFound, "not_found")
		problem(t, cancelDraft(t.Context(), replica, otherProductDraftID, 1, `"`+uuid.NewString()+`"`), http.StatusForbidden, "forbidden")
		problem(t, cancelDraft(t.Context(), replica, draftB.DraftID, 2, `"`+uuid.NewString()+`"`), http.StatusConflict, "version_conflict")
		assertSQLTrue(t, observer, `SELECT bool_and(status='draft' AND revision=1) FROM app.order_draft`)
		assertSQLTrue(t, observer, `SELECT NOT EXISTS(SELECT FROM app.request_receipt WHERE operation='cancel_draft')`)

		first := cancelDraft(t.Context(), replica, draftA.DraftID, 1, cancelKey)
		if first.Code != http.StatusOK {
			t.Fatalf("initial cancel got %d %s", first.Code, first.Body.String())
		}

		_, err = observer.Exec(t.Context(), `REVOKE INSERT ON app.request_receipt FROM orders_app`)
		check(t, err)
		readOnlyReplay := cancelDraft(t.Context(), replica, draftA.DraftID, 1, cancelKey)
		_, err = observer.Exec(t.Context(), `GRANT INSERT ON app.request_receipt TO orders_app`)
		check(t, err)
		if readOnlyReplay.Code != http.StatusOK || !bytes.Equal(readOnlyReplay.Body.Bytes(), first.Body.Bytes()) {
			t.Fatalf("read-only replay got %d %s", readOnlyReplay.Code, readOnlyReplay.Body.String())
		}

		for _, scope := range []struct {
			name        string
			tenantID    string
			principalID string
		}{
			{"other_principal", "10000000-0000-4000-8000-000000000001", uuid.NewString()},
			{"other_tenant", uuid.NewString(), "20000000-0000-4000-8000-000000000001"},
		} {
			ownDraftID := uuid.NewString()
			_, err = observer.Exec(t.Context(), `INSERT INTO app.order_draft
				(tenant_id, draft_id, principal_id, product_id, quantity, amount_minor, currency, offer_revision, expires_at)
				VALUES ($1, $2, $3, $4, 1, 100, 'USD', 7, now()+interval '30 minutes')`,
				scope.tenantID, ownDraftID, scope.principalID, product)
			check(t, err)
			_, otherReplica := mountWithConfig(t, cluster.Config("orders_app"), target, func(*http.Request) handler.Buyer {
				return handler.Buyer{
					TenantID:    uuid.MustParse(scope.tenantID),
					PrincipalID: uuid.MustParse(scope.principalID),
					CanOrder:    func(id uuid.UUID) bool { return id.String() == product },
				}
			})
			problem(t, cancelDraft(t.Context(), otherReplica, draftA.DraftID, 1, cancelKey), http.StatusNotFound, "not_found")
			ownResp := cancelDraft(t.Context(), otherReplica, ownDraftID, 1, cancelKey)
			if ownResp.Code != http.StatusOK {
				t.Fatalf("%s cancel with same key got %d %s", scope.name, ownResp.Code, ownResp.Body.String())
			}
		}

		problem(t, cancelDraft(t.Context(), replica, draftA.DraftID, 2, cancelKey), http.StatusUnprocessableEntity, "idempotency_payload_mismatch")
		problem(t, cancelDraft(t.Context(), replica, draftB.DraftID, 1, cancelKey), http.StatusUnprocessableEntity, "idempotency_payload_mismatch")
		problem(t, cancelDraft(t.Context(), replica, foreignID, 1, cancelKey), http.StatusNotFound, "not_found")
		problem(t, cancelDraft(t.Context(), replica, otherProductDraftID, 1, cancelKey), http.StatusForbidden, "forbidden")
		assertSQLTrue(t, observer, `SELECT status='draft' AND revision=1 FROM app.order_draft WHERE draft_id=$1`, draftB.DraftID)

		_, err = observer.Exec(t.Context(), `UPDATE app.request_receipt SET response_version=2
			WHERE tenant_id='10000000-0000-4000-8000-000000000001' AND principal_id='20000000-0000-4000-8000-000000000001' AND operation='cancel_draft'`)
		check(t, err)
		problem(t, cancelDraft(t.Context(), replica, draftA.DraftID, 1, cancelKey), http.StatusInternalServerError, "outcome_unknown")
		_, err = observer.Exec(t.Context(), `UPDATE app.request_receipt SET response_version=1, comparison_version=2
			WHERE tenant_id='10000000-0000-4000-8000-000000000001' AND principal_id='20000000-0000-4000-8000-000000000001' AND operation='cancel_draft'`)
		check(t, err)
		problem(t, cancelDraft(t.Context(), replica, draftA.DraftID, 1, cancelKey), http.StatusInternalServerError, "outcome_unknown")
		_, err = observer.Exec(t.Context(), `UPDATE app.request_receipt SET comparison_version=1
			WHERE tenant_id='10000000-0000-4000-8000-000000000001' AND principal_id='20000000-0000-4000-8000-000000000001' AND operation='cancel_draft'`)
		check(t, err)
		_, err = observer.Exec(t.Context(), `UPDATE app.request_receipt SET http_status=201
			WHERE tenant_id='10000000-0000-4000-8000-000000000001' AND principal_id='20000000-0000-4000-8000-000000000001' AND operation='cancel_draft'`)
		check(t, err)
		problem(t, cancelDraft(t.Context(), replica, draftA.DraftID, 1, cancelKey), http.StatusInternalServerError, "outcome_unknown")
		_, err = observer.Exec(t.Context(), `UPDATE app.request_receipt SET http_status=200,
			response=jsonb_set(response, '{status}', '"draft"')
			WHERE tenant_id='10000000-0000-4000-8000-000000000001' AND principal_id='20000000-0000-4000-8000-000000000001' AND operation='cancel_draft'`)
		check(t, err)
		problem(t, cancelDraft(t.Context(), replica, draftA.DraftID, 1, cancelKey), http.StatusInternalServerError, "outcome_unknown")
		_, err = observer.Exec(t.Context(), `UPDATE app.request_receipt SET
			response=jsonb_set(response, '{status}', '"cancelled"')
			WHERE tenant_id='10000000-0000-4000-8000-000000000001' AND principal_id='20000000-0000-4000-8000-000000000001' AND operation='cancel_draft'`)
		check(t, err)

		draftDel := createDraft(t, replica)
		delKey := `"` + uuid.NewString() + `"`
		if w := cancelDraft(t.Context(), replica, draftDel.DraftID, 1, delKey); w.Code != http.StatusOK {
			t.Fatalf("cancel before delete returned %d %s", w.Code, w.Body.String())
		}
		_, err = observer.Exec(t.Context(), `DELETE FROM app.draft_request WHERE draft_id=$1`, draftDel.DraftID)
		check(t, err)
		_, err = observer.Exec(t.Context(), `DELETE FROM app.order_draft WHERE draft_id=$1`, draftDel.DraftID)
		check(t, err)
		problem(t, cancelDraft(t.Context(), replica, draftDel.DraftID, 1, delKey), http.StatusForbidden, "forbidden")

		_, err = observer.Exec(t.Context(), `UPDATE app.order_draft SET principal_id=$1 WHERE draft_id=$2`, uuid.NewString(), draftA.DraftID)
		check(t, err)
		problem(t, cancelDraft(t.Context(), replica, draftA.DraftID, 1, cancelKey), http.StatusForbidden, "forbidden")
		_, err = observer.Exec(t.Context(), `UPDATE app.order_draft SET principal_id='20000000-0000-4000-8000-000000000001' WHERE draft_id=$1`, draftA.DraftID)
		check(t, err)

		allowProduct1.Store(false)
		deniedExact := cancelDraft(t.Context(), replica, draftA.DraftID, 1, cancelKey)
		problem(t, deniedExact, http.StatusForbidden, "forbidden")
		if strings.Contains(deniedExact.Body.String(), draftA.DraftID) || strings.Contains(deniedExact.Body.String(), "cancelled") {
			t.Fatalf("revoked replay disclosed draft details: %s", deniedExact.Body.String())
		}
		problem(t, cancelDraft(t.Context(), replica, draftA.DraftID, 2, cancelKey), http.StatusForbidden, "forbidden")
		problem(t, cancelDraft(t.Context(), replica, draftB.DraftID, 1, cancelKey), http.StatusForbidden, "forbidden")

		allowProduct1.Store(true)
		_, err = observer.Exec(t.Context(), `UPDATE app.order_draft SET revision=3 WHERE draft_id=$1`, draftA.DraftID)
		check(t, err)
		historical := cancelDraft(t.Context(), replica, draftA.DraftID, 1, cancelKey)
		if historical.Code != http.StatusOK || !bytes.Equal(historical.Body.Bytes(), first.Body.Bytes()) {
			t.Fatalf("historical replay changed after live mutation: %d %s", historical.Code, historical.Body.String())
		}

		if !service.Ready(t.Context()) {
			t.Fatal("service not ready with full grants")
		}
		_, err = observer.Exec(t.Context(), `REVOKE SELECT (product_id) ON app.order_draft FROM orders_app`)
		check(t, err)
		if service.Ready(t.Context()) {
			t.Fatal("service stayed ready after revoking SELECT (product_id) on app.order_draft")
		}
		_, err = observer.Exec(t.Context(), `GRANT SELECT (product_id) ON app.order_draft TO orders_app`)
		check(t, err)
		if !service.Ready(t.Context()) {
			t.Fatal("service did not recover readiness after restoring SELECT (product_id)")
		}
		_, err = observer.Exec(t.Context(), `REVOKE SELECT ON app.request_receipt FROM orders_app;
			GRANT SELECT (tenant_id, principal_id, idempotency_key, comparison_version, intent, response_version, http_status, response, accepted_at)
			ON app.request_receipt TO orders_app`)
		check(t, err)
		if service.Ready(t.Context()) {
			t.Fatal("service stayed ready after revoking SELECT (operation) on app.request_receipt")
		}
		_, err = observer.Exec(t.Context(), `GRANT SELECT ON app.request_receipt TO orders_app`)
		check(t, err)
		if !service.Ready(t.Context()) {
			t.Fatal("service did not recover readiness after restoring SELECT on app.request_receipt")
		}

		blocker, err := pgx.Connect(t.Context(), cluster.AdminDSN("orders"))
		check(t, err)
		defer blocker.Close(t.Context())
		tx, err := blocker.Begin(t.Context())
		check(t, err)
		var locked string
		check(t, tx.QueryRow(t.Context(), `SELECT draft_id::text FROM app.order_draft WHERE draft_id=$1 FOR UPDATE`, draftB.DraftID).Scan(&locked))
		keyB := `"` + uuid.NewString() + `"`
		problem(t, cancelDraft(t.Context(), replica, draftB.DraftID, 1, keyB), http.StatusServiceUnavailable, "dependency_unavailable")
		check(t, tx.Rollback(t.Context()))
		assertSQLTrue(t, observer, `SELECT status='draft' AND revision=1 FROM app.order_draft WHERE draft_id=$1`, draftB.DraftID)
		afterTimeout := cancelDraft(t.Context(), replica, draftB.DraftID, 1, keyB)
		if afterTimeout.Code != http.StatusOK {
			t.Fatalf("retry after lock timeout returned %d %s", afterTimeout.Code, afterTimeout.Body.String())
		}
		assertSQLTrue(t, observer, `SELECT status='cancelled' AND revision=2 FROM app.order_draft WHERE draft_id=$1`, draftB.DraftID)
	})

	t.Run("review_regressions", func(t *testing.T) {
		reset(t)
		singleCfg := cluster.Config("orders_app")
		singleCfg.MaxConns = 1
		var panicNext atomic.Bool
		auth := func(r *http.Request) handler.Buyer {
			b := buyer.Access("")(r)
			b.CanOrder = func(id uuid.UUID) bool {
				if panicNext.CompareAndSwap(true, false) {
					panic("synthetic_can_order_panic")
				}
				return id.String() == product
			}
			return b
		}
		singleSvc, singleReplica := mountWithConfig(t, singleCfg, target, auth)
		draft := createDraft(t, singleReplica)

		t.Run("pool_acquire_timeout_returns_503", func(t *testing.T) {
			held, err := singleSvc.Drafts.Store.Pool.Acquire(t.Context())
			check(t, err)
			defer held.Release()
			problem(t, cancelDraft(t.Context(), singleReplica, draft.DraftID, 1, `"`+uuid.NewString()+`"`), http.StatusServiceUnavailable, "dependency_unavailable")
		})

		t.Run("foreign_principal_does_not_wait_on_locked_draft", func(t *testing.T) {
			otherPrincipal := uuid.New()
			_, foreignReplica := mountWithConfig(t, cluster.Config("orders_app"), target, func(*http.Request) handler.Buyer {
				return handler.Buyer{
					TenantID:    uuid.MustParse("10000000-0000-4000-8000-000000000001"),
					PrincipalID: otherPrincipal,
					CanOrder:    func(id uuid.UUID) bool { return id.String() == product },
				}
			})
			blocker, err := pgx.Connect(t.Context(), cluster.AdminDSN("orders"))
			check(t, err)
			defer blocker.Close(t.Context())
			tx, err := blocker.Begin(t.Context())
			check(t, err)
			defer func() { _ = tx.Rollback(t.Context()) }()
			var locked string
			check(t, tx.QueryRow(t.Context(), `SELECT draft_id::text FROM app.order_draft WHERE draft_id=$1 FOR UPDATE`, draft.DraftID).Scan(&locked))
			problem(t, cancelDraft(t.Context(), foreignReplica, draft.DraftID, 1, `"`+uuid.NewString()+`"`), http.StatusNotFound, "not_found")
			check(t, tx.Rollback(t.Context()))
		})

		t.Run("replay_panic_releases_pool_connection", func(t *testing.T) {
			cancelKey := `"` + uuid.NewString() + `"`
			okResp := cancelDraft(t.Context(), singleReplica, draft.DraftID, 1, cancelKey)
			if okResp.Code != http.StatusOK {
				t.Fatalf("initial cancel returned %d %s", okResp.Code, okResp.Body.String())
			}
			panicNext.Store(true)
			panicked := cancelDraft(t.Context(), singleReplica, draft.DraftID, 1, cancelKey)
			if panicked.Code != http.StatusInternalServerError {
				t.Fatalf("panicking replay returned %d %s", panicked.Code, panicked.Body.String())
			}
			if got := singleSvc.Drafts.Store.Pool.Stat().AcquiredConns(); got != 0 {
				t.Fatalf("panicking replay leaked %d pool connections", got)
			}
			recovered := cancelDraft(t.Context(), singleReplica, draft.DraftID, 1, cancelKey)
			if recovered.Code != http.StatusOK || !bytes.Equal(recovered.Body.Bytes(), okResp.Body.Bytes()) {
				t.Fatalf("replay after panic returned %d %s", recovered.Code, recovered.Body.String())
			}
		})
	})

	t.Run("savetx_race_mismatch_and_revocation", func(t *testing.T) {
		reset(t)
		_, replicaWinner := mountWithConfig(t, cluster.Config("orders_app"), target, buyer.Access(""))
		_, replicaMismatch := mountWithConfig(t, cluster.Config("orders_app"), target, buyer.Access(""))
		_, replicaRevoked := mountWithConfig(t, cluster.Config("orders_app"), target, func(r *http.Request) handler.Buyer {
			b := buyer.Access("")(r)
			b.CanOrder = func(uuid.UUID) bool { return false }
			return b
		})
		draftA := createDraft(t, replicaWinner)
		draftB := createDraft(t, replicaWinner)
		release := installCommitBarrier(t, observer, 934, "cancelled")

		cancelKey := `"` + uuid.NewString() + `"`
		resWinner := make(chan *httptest.ResponseRecorder, 1)
		go func() { resWinner <- cancelDraft(t.Context(), replicaWinner, draftA.DraftID, 1, cancelKey) }()

		awaitSQL(t, observer, `SELECT EXISTS (
			SELECT FROM pg_stat_activity
			WHERE usename='orders_app' AND lower(query)='commit'
			  AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
		)`)
		var winnerPID int32
		check(t, observer.QueryRow(t.Context(), `SELECT pid FROM pg_stat_activity
			WHERE usename='orders_app' AND lower(query)='commit'
			  AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`).Scan(&winnerPID))

		resMismatch := make(chan *httptest.ResponseRecorder, 1)
		resRevoked := make(chan *httptest.ResponseRecorder, 1)
		go func() { resMismatch <- cancelDraft(t.Context(), replicaMismatch, draftB.DraftID, 1, cancelKey) }()
		go func() { resRevoked <- cancelDraft(t.Context(), replicaRevoked, draftA.DraftID, 1, cancelKey) }()

		awaitSQL(t, observer, `SELECT count(*)=2 FROM pg_stat_activity
			WHERE usename='orders_app' AND pid<>$1 AND $1=ANY(pg_blocking_pids(pid))`, winnerPID)

		release()

		gotWinner := <-resWinner
		if gotWinner.Code != http.StatusOK {
			t.Fatalf("winner got %d %s", gotWinner.Code, gotWinner.Body.String())
		}
		gotMismatch := <-resMismatch
		problem(t, gotMismatch, http.StatusUnprocessableEntity, "idempotency_payload_mismatch")
		if strings.Contains(gotMismatch.Body.String(), draftA.DraftID) || strings.Contains(gotMismatch.Body.String(), "cancelled") {
			t.Fatalf("savetx mismatch disclosed saved draft: %s", gotMismatch.Body.String())
		}
		gotRevoked := <-resRevoked
		problem(t, gotRevoked, http.StatusForbidden, "forbidden")
		if strings.Contains(gotRevoked.Body.String(), draftA.DraftID) || strings.Contains(gotRevoked.Body.String(), "cancelled") {
			t.Fatalf("savetx revoked replay disclosed saved draft: %s", gotRevoked.Body.String())
		}
		assertSQLTrue(t, observer, `SELECT status='cancelled' AND revision=2 FROM app.order_draft WHERE draft_id=$1`, draftA.DraftID)
		assertSQLTrue(t, observer, `SELECT status='draft' AND revision=1 FROM app.order_draft WHERE draft_id=$1`, draftB.DraftID)
		assertSQLTrue(t, observer, `SELECT count(*)=1 FROM app.request_receipt WHERE operation='cancel_draft'`)
		if got := transitionCount(t, observer); got != 1 {
			t.Fatalf("expected 1 transition, got %d", got)
		}
	})

	t.Run("commit_deadline_unknown_and_precommit_timeouts", func(t *testing.T) {
		reset(t)
		gate := cluster.Gate(t, "orders_app")
		defer gate.Drop()
		_, replicaA := mountWithConfig(t, gate.Config, target, buyer.Access(""))
		_, replicaB := mountWithConfig(t, cluster.Config("orders_app"), target, buyer.Access(""))

		draftLock := createDraft(t, replicaB)
		blocker, err := pgx.Connect(t.Context(), cluster.AdminDSN("orders"))
		check(t, err)
		defer blocker.Close(t.Context())
		tx, err := blocker.Begin(t.Context())
		check(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()
		var locked string
		check(t, tx.QueryRow(t.Context(), `SELECT draft_id::text FROM app.order_draft WHERE draft_id=$1 FOR UPDATE`, draftLock.DraftID).Scan(&locked))

		timeoutKey := `"` + uuid.NewString() + `"`
		tightCtx, tightCancel := context.WithTimeout(t.Context(), 900*time.Millisecond)
		problem(t, cancelDraft(tightCtx, replicaB, draftLock.DraftID, 1, timeoutKey), http.StatusGatewayTimeout, "timeout")
		tightCancel()

		shortAcquireCtx, shortAcquireCancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		problem(t, cancelDraft(shortAcquireCtx, replicaB, draftLock.DraftID, 1, timeoutKey), http.StatusGatewayTimeout, "timeout")
		shortAcquireCancel()

		assertSQLTrue(t, observer, `SELECT status='draft' AND revision=1 FROM app.order_draft WHERE draft_id=$1`, draftLock.DraftID)
		assertSQLTrue(t, observer, `SELECT NOT EXISTS(SELECT FROM app.request_receipt WHERE operation='cancel_draft')`)
		if got := transitionCount(t, observer); got != 0 {
			t.Fatalf("expected 0 transitions after pre-commit timeouts, got %d", got)
		}
		check(t, tx.Rollback(t.Context()))
		afterTimeout := cancelDraft(t.Context(), replicaB, draftLock.DraftID, 1, timeoutKey)
		if afterTimeout.Code != http.StatusOK {
			t.Fatalf("retry after pre-commit timeout got %d %s", afterTimeout.Code, afterTimeout.Body.String())
		}

		draftCommit := createDraft(t, replicaB)
		release := installCommitBarrier(t, observer, 933, "cancelled")
		commitKey := `"` + uuid.NewString() + `"`
		res := make(chan *httptest.ResponseRecorder, 1)
		go func() { res <- cancelDraft(t.Context(), replicaA, draftCommit.DraftID, 1, commitKey) }()

		awaitSQL(t, observer, `SELECT EXISTS (
			SELECT FROM pg_stat_activity
			WHERE usename='orders_app' AND lower(query)='commit'
			  AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
		)`)
		gate.Hold()
		release()
		gate.Wait(t)

		gotCommitTimeout := <-res
		problem(t, gotCommitTimeout, http.StatusInternalServerError, "outcome_unknown")
		gate.Drop()
		assertSQLTrue(t, observer, `SELECT status='cancelled' AND revision=2 FROM app.order_draft WHERE draft_id=$1`, draftCommit.DraftID)
		recovered := cancelDraft(t.Context(), replicaB, draftCommit.DraftID, 1, commitKey)
		if recovered.Code != http.StatusOK {
			t.Fatalf("replay after commit deadline returned %d %s", recovered.Code, recovered.Body.String())
		}
	})

	t.Run("observability_logs_spans_and_metrics", func(t *testing.T) {
		reset(t)
		recorder := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
		prevTP := otel.GetTracerProvider()
		otel.SetTracerProvider(tp)
		reader := sdkmetric.NewManualReader()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		prevMP := otel.GetMeterProvider()
		otel.SetMeterProvider(mp)
		t.Cleanup(func() {
			otel.SetTracerProvider(prevTP)
			otel.SetMeterProvider(prevMP)
			if err := tp.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
			if err := mp.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		})

		var allow atomic.Bool
		allow.Store(true)
		_, replica := mountWithConfig(t, cluster.Config("orders_app"), target, func(r *http.Request) handler.Buyer {
			b := buyer.Access("")(r)
			b.CanOrder = func(id uuid.UUID) bool { return allow.Load() && id.String() == product }
			return b
		})

		draftOK := createDraft(t, replica)
		draftExpired := createDraft(t, replica)
		draftContended := createDraft(t, replica)
		_, err := observer.Exec(t.Context(), `UPDATE app.order_draft SET expires_at=now()-interval '1 minute' WHERE draft_id=$1`, draftExpired.DraftID)
		check(t, err)

		logs := logtest.NewCollector(t)
		recorder.Reset()

		type expectation struct {
			ref     string
			outcome string
		}
		var expected []expectation
		var rawKeys []string
		scopeRef := func(raw string) string {
			rawKeys = append(rawKeys, raw)
			return idempotency.Scope{
				TenantID:    "10000000-0000-4000-8000-000000000001",
				PrincipalID: "20000000-0000-4000-8000-000000000001",
				Operation:   repository.CancelOperation,
				Key:         raw,
			}.Ref()
		}
		record := func(raw, wantOutcome string) string {
			expected = append(expected, expectation{ref: scopeRef(raw), outcome: wantOutcome})
			return `"` + raw + `"`
		}

		problem(t, cancelDraft(t.Context(), replica, uuid.NewString(), 1, record(uuid.NewString(), "failed")), http.StatusNotFound, "not_found")
		problem(t, cancelDraft(t.Context(), replica, draftOK.DraftID, 2, record(uuid.NewString(), "failed")), http.StatusConflict, "version_conflict")
		problem(t, cancelDraft(t.Context(), replica, draftExpired.DraftID, 1, record(uuid.NewString(), "failed")), http.StatusConflict, "conflict")

		winRaw := uuid.NewString()
		if w := cancelDraft(t.Context(), replica, draftOK.DraftID, 1, record(winRaw, "created")); w.Code != http.StatusOK {
			t.Fatalf("cancel returned %d %s", w.Code, w.Body.String())
		}
		if w := cancelDraft(t.Context(), replica, draftOK.DraftID, 1, record(winRaw, "replayed")); w.Code != http.StatusOK {
			t.Fatalf("replay returned %d %s", w.Code, w.Body.String())
		}
		problem(t, cancelDraft(t.Context(), replica, draftOK.DraftID, 2, record(winRaw, "mismatch")), http.StatusUnprocessableEntity, "idempotency_payload_mismatch")
		allow.Store(false)
		problem(t, cancelDraft(t.Context(), replica, draftOK.DraftID, 1, record(winRaw, "denied")), http.StatusForbidden, "forbidden")
		allow.Store(true)

		_, err = observer.Exec(t.Context(), `UPDATE app.request_receipt SET http_status=201 WHERE idempotency_key=$1`, winRaw)
		check(t, err)
		problem(t, cancelDraft(t.Context(), replica, draftOK.DraftID, 1, record(winRaw, "unknown")), http.StatusInternalServerError, "outcome_unknown")
		_, err = observer.Exec(t.Context(), `UPDATE app.request_receipt SET http_status=200 WHERE idempotency_key=$1`, winRaw)
		check(t, err)

		blocker, err := pgx.Connect(t.Context(), cluster.AdminDSN("orders"))
		check(t, err)
		defer blocker.Close(t.Context())
		tx, err := blocker.Begin(t.Context())
		check(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()
		var locked string
		check(t, tx.QueryRow(t.Context(), `SELECT draft_id::text FROM app.order_draft WHERE draft_id=$1 FOR UPDATE`, draftContended.DraftID).Scan(&locked))
		var blockerPID int32
		check(t, tx.QueryRow(t.Context(), `SELECT pg_backend_pid()`).Scan(&blockerPID))

		problem(t, cancelDraft(t.Context(), replica, draftContended.DraftID, 1, record(uuid.NewString(), "unavailable")), http.StatusServiceUnavailable, "dependency_unavailable")

		tightCtx, tightCancel := context.WithTimeout(t.Context(), 900*time.Millisecond)
		problem(t, cancelDraft(tightCtx, replica, draftContended.DraftID, 1, record(uuid.NewString(), "timeout")), http.StatusGatewayTimeout, "timeout")
		tightCancel()

		cancelCtx, cancelReq := context.WithCancel(t.Context())
		cancelDone := make(chan *httptest.ResponseRecorder, 1)
		canceledKey := record(uuid.NewString(), "canceled")
		go func() { cancelDone <- cancelDraft(cancelCtx, replica, draftContended.DraftID, 1, canceledKey) }()
		awaitSQL(t, observer, `SELECT EXISTS (
			SELECT FROM pg_stat_activity WHERE usename='orders_app' AND $1=ANY(pg_blocking_pids(pid))
		)`, blockerPID)
		cancelReq()
		<-cancelDone
		check(t, tx.Rollback(t.Context()))

		_, err = observer.Exec(t.Context(), `CREATE FUNCTION app.abort_cancel_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION 'synthetic commit abort' USING ERRCODE = '40001';
		END;
		$$;
		CREATE CONSTRAINT TRIGGER abort_cancel_commit AFTER UPDATE ON app.order_draft
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.status='cancelled')
			EXECUTE FUNCTION app.abort_cancel_commit()`)
		check(t, err)
		dropAbortTrigger := func() {
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cleanCancel()
			if _, err := observer.Exec(cleanCtx, `DROP TRIGGER IF EXISTS abort_cancel_commit ON app.order_draft;
				DROP FUNCTION IF EXISTS app.abort_cancel_commit()`); err != nil {
				t.Errorf("drop abort_cancel_commit: %v", err)
			}
		}
		t.Cleanup(dropAbortTrigger)
		abortRaw := uuid.NewString()
		problem(t, cancelDraft(t.Context(), replica, draftContended.DraftID, 1, record(abortRaw, "aborted")), http.StatusServiceUnavailable, "dependency_unavailable")
		dropAbortTrigger()
		assertSQLTrue(t, observer, `SELECT status='draft' AND revision=1 FROM app.order_draft WHERE draft_id=$1`, draftContended.DraftID)
		if w := cancelDraft(t.Context(), replica, draftContended.DraftID, 1, record(abortRaw, "created")); w.Code != http.StatusOK {
			t.Fatalf("retry after commit abort got %d %s", w.Code, w.Body.String())
		}

		rawLog := logs.String()
		for _, k := range rawKeys {
			if strings.Contains(rawLog, k) {
				t.Fatalf("raw idempotency key %s leaked into logs", k)
			}
		}
		var gotLogs []expectation
		for line := range strings.Lines(rawLog) {
			var event struct {
				Content   string `json:"content"`
				Route     string `json:"route"`
				OpRef     string `json:"op_ref"`
				OpOutcome string `json:"op_outcome"`
			}
			if json.Unmarshal([]byte(line), &event) == nil && event.Content == "http request" && event.Route == "/v1/drafts/:draftId/cancel" {
				gotLogs = append(gotLogs, expectation{ref: event.OpRef, outcome: event.OpOutcome})
			}
		}
		if !slices.Equal(gotLogs, expected) {
			t.Fatalf("log operation outcomes = %+v, want %+v", gotLogs, expected)
		}

		var gotSpans []expectation
		for _, span := range recorder.Ended() {
			attrs := make(map[string]string, len(span.Attributes()))
			for _, kv := range span.Attributes() {
				attrs[string(kv.Key)] = kv.Value.AsString()
			}
			if attrs["http.route"] != "/v1/drafts/:draftId/cancel" {
				continue
			}
			for _, k := range rawKeys {
				if strings.Contains(fmt.Sprint(span.Attributes()), k) {
					t.Fatalf("raw idempotency key %s leaked into span", k)
				}
			}
			gotSpans = append(gotSpans, expectation{ref: attrs["operation.ref"], outcome: attrs["operation.outcome"]})
		}
		if !slices.Equal(gotSpans, expected) {
			t.Fatalf("span operation outcomes = %+v, want %+v", gotSpans, expected)
		}

		var rm metricdata.ResourceMetrics
		check(t, reader.Collect(t.Context(), &rm))
		gotMetrics := map[string]int64{}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Name != "idempotency_outcomes_total" {
					continue
				}
				sum, ok := m.Data.(metricdata.Sum[int64])
				if !ok {
					continue
				}
				for _, dp := range sum.DataPoints {
					route, _ := dp.Attributes.Value("http.route")
					outcome, _ := dp.Attributes.Value("op_outcome")
					if route.AsString() == "/v1/drafts/:draftId/cancel" {
						gotMetrics[outcome.AsString()] += dp.Value
					}
				}
			}
		}
		wantMetrics := map[string]int64{}
		for _, e := range expected {
			wantMetrics[e.outcome]++
		}
		if len(gotMetrics) != len(wantMetrics) {
			t.Fatalf("idempotency_outcomes_total = %v, want %v", gotMetrics, wantMetrics)
		}
		for k, wantCount := range wantMetrics {
			if gotMetrics[k] != wantCount {
				t.Fatalf("idempotency_outcomes_total[%q] = %d, want %d (all=%v)", k, gotMetrics[k], wantCount, gotMetrics)
			}
		}
	})

	t.Run("refusal_leaves_key_unbound_across_extend", func(t *testing.T) {
		reset(t)
		service, replica := mountWithConfig(t, cluster.Config("orders_app"), target, buyer.Access(""))
		draft := createDraft(t, replica)

		cancelKey := `"` + uuid.NewString() + `"`
		problem(t, cancelDraft(t.Context(), replica, draft.DraftID, 2, cancelKey), http.StatusConflict, "version_conflict")
		assertSQLTrue(t, observer, `SELECT status='draft' AND revision=1 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
		assertSQLTrue(t, observer, `SELECT NOT EXISTS(SELECT FROM app.request_receipt WHERE operation='cancel_draft')`)
		if got := transitionCount(t, observer); got != 0 {
			t.Fatalf("expected 0 transitions after 409 refusal, got %d", got)
		}

		tx, err := service.Drafts.Store.Pool.Begin(t.Context())
		check(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()
		check(t, expiry.Extend(t.Context(), tx, service.Drafts.Store.Inserter, expiry.DraftExpiryCheck{
			TenantID: "10000000-0000-4000-8000-000000000001",
			DraftID:  draft.DraftID,
			Revision: 1,
		}, draft.ExpiresAt.Add(15*time.Minute)))
		check(t, tx.Commit(t.Context()))
		assertSQLTrue(t, observer, `SELECT status='draft' AND revision=2 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
		assertSQLTrue(t, observer, `SELECT count(*)=2 FROM app.river_job WHERE kind='order_draft_expiry_v1'`)
		if got := transitionCount(t, observer); got != 1 {
			t.Fatalf("expected 1 transition after extend, got %d", got)
		}

		accepted := cancelDraft(t.Context(), replica, draft.DraftID, 2, cancelKey)
		if accepted.Code != http.StatusOK {
			t.Fatalf("cancel after extend with unbound key got %d %s", accepted.Code, accepted.Body.String())
		}
		var canceled repository.CancelResponse
		check(t, json.Unmarshal(accepted.Body.Bytes(), &canceled))
		if canceled != (repository.CancelResponse{DraftID: draft.DraftID, Status: "cancelled", Revision: 3}) {
			t.Fatalf("unexpected cancel response after extend: %+v", canceled)
		}
		assertSQLTrue(t, observer, `SELECT status='cancelled' AND revision=3 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
		assertSQLTrue(t, observer, `SELECT count(*)=1 FROM app.request_receipt WHERE operation='cancel_draft'`)
		if got := transitionCount(t, observer); got != 2 {
			t.Fatalf("expected 2 transitions after extend and cancel, got %d", got)
		}

		replay := cancelDraft(t.Context(), replica, draft.DraftID, 2, cancelKey)
		if replay.Code != http.StatusOK || !bytes.Equal(replay.Body.Bytes(), accepted.Body.Bytes()) {
			t.Fatalf("replay after extend cancel got %d %s", replay.Code, replay.Body.String())
		}
		assertSQLTrue(t, observer, `SELECT status='cancelled' AND revision=3 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
		assertSQLTrue(t, observer, `SELECT count(*)=1 FROM app.request_receipt WHERE operation='cancel_draft'`)
		if got := transitionCount(t, observer); got != 2 {
			t.Fatalf("replay must not trigger another transition, got %d", got)
		}

		_, err = observer.Exec(t.Context(), `UPDATE app.river_job SET scheduled_at=now() WHERE kind='order_draft_expiry_v1'`)
		check(t, err)
		stopWorker := startExpiryWorker(t, cluster)
		awaitSQL(t, observer, `SELECT count(*)=2 FROM app.river_job WHERE kind='order_draft_expiry_v1' AND state='completed' AND attempt=1`)
		stopWorker()
		assertSQLTrue(t, observer, `SELECT status='cancelled' AND revision=3 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
		assertSQLTrue(t, observer, `SELECT count(*)=1 FROM app.request_receipt WHERE operation='cancel_draft'`)
		if got := transitionCount(t, observer); got != 2 {
			t.Fatalf("scheduled expiry jobs must not mutate cancelled draft, got %d transitions", got)
		}

		afterWorkerReplay := cancelDraft(t.Context(), replica, draft.DraftID, 2, cancelKey)
		if afterWorkerReplay.Code != http.StatusOK || !bytes.Equal(afterWorkerReplay.Body.Bytes(), accepted.Body.Bytes()) {
			t.Fatalf("replay after expiry jobs got %d %s", afterWorkerReplay.Code, afterWorkerReplay.Body.String())
		}
	})
}
