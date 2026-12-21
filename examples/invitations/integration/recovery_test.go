//go:build integration

package integration_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"example.com/backend/examples/invitations/jobs/producer"
	"example.com/backend/examples/invitations/jobs/worker"
	platform "example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/pgtest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx/logtest"
)

type stopAfterCompletion struct{ stop context.CancelFunc }

func (s *stopAfterCompletion) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.Contains(q.SQL, "JobSetStateIfRunningMany") {
		return context.WithValue(ctx, s, true)
	}
	return ctx
}

func (s *stopAfterCompletion) TraceQueryEnd(ctx context.Context, c *pgx.Conn, q pgx.TraceQueryEndData) {
	if ctx.Value(s) == true && q.Err == nil && c.PgConn().TxStatus() == 'T' {
		s.stop()
		<-ctx.Done()
	}
}

func TestInvitationDispatch(t *testing.T) {
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("invitations"))
	check(t, err)
	defer admin.Close(t.Context())
	app, err := postgres.NewPool(ctx, "invitations", cluster.Config("invitations_app"))
	check(t, err)
	defer app.Close()
	pool, err := postgres.NewWorkerPool(ctx, "invitations", cluster.Config("invitations_worker"))
	check(t, err)
	defer pool.Close()
	enqueue, err := producer.New()
	check(t, err)
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := admin.Exec(ctx, query, args...)
		check(t, err)
	}
	matches := func(query string, args ...any) bool {
		t.Helper()
		var ok bool
		check(t, admin.QueryRow(ctx, query, args...).Scan(&ok))
		return ok
	}
	assert := func(query string, args ...any) {
		t.Helper()
		if !matches(query, args...) {
			t.Fatalf("condition failed: %s", query)
		}
	}
	verify, err := os.ReadFile("../jobs/verify.sql")
	check(t, err)
	assert(string(verify))
	const (
		active   = "044bd3a3-4f66-4776-868f-258e951ef287"
		revoked  = "f8106eae-a464-4341-b453-6148ab417382"
		expired  = "6a73beed-d798-47d1-8105-42ed3eeae3fc"
		rejected = "7e5cd30f-cea4-4c33-9bbc-247cd68a0522"
	)
	const opRef = "0123456789abcdef"
	logs := logtest.NewCollector(t)
	for _, id := range []string{active, revoked, expired, rejected} {
		tx, err := app.Begin(ctx)
		check(t, err)
		_, err = tx.Exec(ctx, `INSERT INTO app.invitations (id, team_id, created_by, email)
			VALUES ($1, gen_random_uuid(), gen_random_uuid(), 'guest@example.test')`, id)
		if err == nil {
			enqueueCtx := ctx
			if id == active {
				enqueueCtx = local.WithOperationRef(ctx, opRef)
			}
			err = enqueue(enqueueCtx, tx, id)
		}
		if err != nil {
			check(t, tx.Rollback(ctx))
			t.Fatal(err)
		}
		check(t, tx.Commit(ctx))
	}
	assert(`SELECT count(DISTINCT d.invitation_id)=4 FROM app.river_job j JOIN app.invitation_dispatch d
		ON j.args=jsonb_build_object('invitation_id',d.invitation_id)
		WHERE j.kind='invitation_dispatch_v1' AND j.queue='default' AND j.state='available'
		AND d.prepared_at IS NULL AND d.cancelled_at IS NULL AND d.prepare_by > now()`)
	assert(`SELECT metadata->>'op_ref'=$1 FROM app.river_job WHERE args->>'invitation_id'=$2`, opRef, active)
	exec("REVOKE UPDATE (cancelled_at) ON app.invitation_dispatch FROM invitations_worker")
	assert("SELECT NOT (" + string(verify) + ")")
	if err := worker.Run(ctx, pool); !errors.Is(err, platform.ErrAccess) {
		t.Fatalf("missing cancellation grant: %v", err)
	}
	exec("GRANT UPDATE (cancelled_at) ON app.invitation_dispatch TO invitations_worker")
	exec("UPDATE app.river_job SET kind='unknown' WHERE args->>'invitation_id'=$1", active)
	if err := worker.Run(ctx, pool); !errors.Is(err, platform.ErrUnknownKind) {
		t.Fatalf("unregistered retained kind: %v", err)
	}
	assert("SELECT bool_and(attempt=0) AND NOT EXISTS (TABLE app.river_leader) FROM app.river_job")
	exec("UPDATE app.river_job SET kind='invitation_dispatch_v1' WHERE kind='unknown'")
	exec("UPDATE app.invitations SET access_revoked=true WHERE id=$1", revoked)
	exec("UPDATE app.invitation_dispatch SET prepare_by=now() WHERE invitation_id=$1", expired)
	exec("UPDATE app.river_job SET max_attempts=1 WHERE args->>'invitation_id'=$1", rejected)
	exec(`CREATE FUNCTION app.reject_completion() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			NEW.state := 'discarded';
			RETURN NEW;
		END;
		$$;
		CREATE TRIGGER reject_completion BEFORE UPDATE ON app.river_job
		FOR EACH ROW WHEN (NEW.state='completed' AND NEW.max_attempts=1) EXECUTE FUNCTION app.reject_completion()`)
	process := func() {
		t.Helper()
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- worker.Run(run, pool) }()
		defer func() {
			stop()
			check(t, <-done)
		}()
		for !matches("SELECT bool_and(finalized_at IS NOT NULL) FROM app.river_job") {
			time.Sleep(10 * time.Millisecond)
		}
	}
	process()
	if !strings.Contains(logs.String(), `"op_ref":"`+opRef+`"`) || !strings.Contains(logs.String(), `"job_id":`) {
		t.Fatalf("missing correlated op_ref or job_id in river attempt logs: %s", logs.String())
	}
	assert("SELECT count(*)=3 FROM app.river_job WHERE state='completed'")
	assert(`SELECT prepared_at IS NOT NULL AND prepared_at < prepare_by AND cancelled_at IS NULL
		FROM app.invitation_dispatch WHERE invitation_id=$1`, active)
	assert(`SELECT count(*)=2 FROM app.invitation_dispatch WHERE invitation_id IN ($1,$2)
		AND prepared_at IS NULL AND cancelled_at IS NOT NULL`, revoked, expired)
	const exhausted = `SELECT j.state='discarded' AND j.attempt=j.max_attempts AND cardinality(j.errors)=1
		AND d.prepared_at IS NULL AND d.cancelled_at IS NULL FROM app.invitation_dispatch d
		JOIN app.river_job j ON j.args->>'invitation_id'=d.invitation_id::text WHERE d.invitation_id=$1`
	assert(exhausted, rejected)
	exec("UPDATE app.invitations SET access_revoked=false WHERE id=$1", revoked)
	exec(`DROP TRIGGER reject_completion ON app.river_job;
		UPDATE app.river_job SET finalized_at=now()-interval '30 days' WHERE state='discarded';
		INSERT INTO app.river_job (kind,queue,args,max_attempts)
		VALUES ('invitation_dispatch_v1','default','{"invitation_id":"f8106eae-a464-4341-b453-6148ab417382"}',1)`)
	run, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	cfg := pool.Config()
	cfg.ConnConfig.Tracer = &stopAfterCompletion{stop}
	interrupted, err := pgxpool.NewWithConfig(run, cfg)
	check(t, err)
	defer interrupted.Close()
	check(t, worker.Run(run, interrupted))
	assert(`SELECT state='available' AND attempt=0 AND cardinality(attempted_by)=1
		AND coalesce(cardinality(errors),0)=0 FROM app.river_job WHERE max_attempts=1 AND id=(SELECT max(id) FROM app.river_job)`)
	process()
	assert(exhausted, rejected)
	assert("SELECT count(*)=4 FROM app.river_job WHERE state='completed'")
	assert("SELECT prepared_at IS NULL AND cancelled_at IS NOT NULL FROM app.invitation_dispatch WHERE invitation_id=$1", revoked)
}
