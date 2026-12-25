//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/logx/logtest"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

type panickingLogWriter struct{}

func (panickingLogWriter) Write([]byte) (int, error) {
	panic("synthetic_log_panic")
}

type ownershipTracer struct {
	mu            sync.Mutex
	onLookupMiss  func()
	panicOnLookup bool
	commitHook    func()
	missFired     bool
}

func (tr *ownershipTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.EqualFold(q.SQL, "commit") {
		tr.mu.Lock()
		fn := tr.commitHook
		tr.mu.Unlock()
		if fn != nil {
			fn()
		}
	}
	return ctx
}

func (tr *ownershipTracer) TraceQueryEnd(_ context.Context, _ *pgx.Conn, q pgx.TraceQueryEndData) {
	if q.Err != nil || !q.CommandTag.Select() {
		return
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.panicOnLookup && q.CommandTag.RowsAffected() == 1 {
		tr.panicOnLookup = false
		panic("synthetic_tracer_lookup_panic")
	}
	if q.CommandTag.RowsAffected() == 0 && tr.onLookupMiss != nil && !tr.missFired {
		tr.missFired = true
		fn := tr.onLookupMiss
		tr.onLookupMiss = nil
		fn()
	}
}

func waitInvPoolIdle(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	deadline := time.Now().Add(500 * time.Millisecond)
	for pool.Stat().AcquiredConns() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := pool.Stat().AcquiredConns(); got != 0 {
		t.Fatalf("pool leaked %d acquired connections", got)
	}
}

func TestInvitationsConnectionOwnership(t *testing.T) {
	db := startDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	newSingleSlot := func(t *testing.T, cfg postgres.Config, tr pgx.QueryTracer) *pgxpool.Pool {
		t.Helper()
		cfg.MaxConns = 1
		base, err := postgres.NewPool(ctx, "invitations", cfg)
		check(t, err)
		pCfg := base.Config()
		base.Close()
		pCfg.ConnConfig.Tracer = tr
		pool, err := pgxpool.NewWithConfig(ctx, pCfg)
		check(t, err)
		t.Cleanup(pool.Close)
		return pool
	}

	seedMember := func(t *testing.T) svc.Actor {
		t.Helper()
		a := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
		_, err := db.Admin.Exec(ctx, `INSERT INTO app.team_members (team_id, account_id, active, can_invite, can_read_invitations)
			VALUES ($1, $2, true, true, true)`, a.TenantID, a.PrincipalID)
		check(t, err)
		return a
	}

	t.Run("acquire_diagnostic_panic_releases_slot", func(t *testing.T) {
		cfg := db.Cluster.Config("invitations_app")
		cfg.MaxConns = 1
		pool, err := postgres.NewPool(ctx, "invitations", cfg)
		check(t, err)
		observer := postgres.Observer{Pool: pool, Message: "invitations postgres"}
		var caught any
		func() {
			defer logx.SetWriter(logx.Reset())
			logx.SetWriter(logx.NewWriter(panickingLogWriter{}))
			defer func() { caught = recover() }()
			conn, err := observer.Acquire(ctx, time.Second, 0)
			check(t, err)
			conn.Release()
		}()
		if got := pool.Stat().AcquiredConns(); got != 0 {
			t.Fatalf("acquire diagnostic panic leaked %d connections", got)
		}
		defer pool.Close()
		if caught != "synthetic_log_panic" {
			t.Fatalf("unexpected panic from acquire diagnostic: %v", caught)
		}
		check(t, pool.Ping(ctx))
	})

	t.Run("lookup_panic_releases_slot_and_unblocks_close", func(t *testing.T) {
		actor := seedMember(t)
		tr := &ownershipTracer{}
		cfg := db.Cluster.Config("invitations_app")
		cfg.MaxConns = 1
		base, err := postgres.NewPool(ctx, "invitations", cfg)
		check(t, err)
		pCfg := base.Config()
		base.Close()
		pCfg.ConnConfig.Tracer = tr
		pool, err := pgxpool.NewWithConfig(ctx, pCfg)
		check(t, err)

		inv := svc.Invitations{DB: pool}
		key := uuid.New().String()
		_, _, err = inv.Create(ctx, actor, key, "panic-release@example.test")
		check(t, err)

		tr.mu.Lock()
		tr.panicOnLookup = true
		tr.mu.Unlock()
		var caught any
		func() {
			defer func() { caught = recover() }()
			_, _, _ = inv.Create(ctx, actor, key, "panic-release@example.test")
		}()
		if caught == nil {
			pool.Close()
			t.Fatal("expected tracer-induced panic during lookup")
		}
		if leaked := pool.Stat().AcquiredConns(); leaked != 0 {
			t.Fatalf("lookup panic leaked %d pool connections", leaked)
		}
		follow, out, err := inv.Create(ctx, actor, uuid.New().String(), "after-panic@example.test")
		if err != nil || follow.ID == "" || out != idempotency.OutcomeCreated {
			t.Fatalf("follow-up Create after lookup panic failed: (%+v, %q, %v)", follow, out, err)
		}
		closed := make(chan struct{})
		go func() {
			pool.Close()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(500 * time.Millisecond):
			t.Fatal("pool.Close hung after lookup panic")
		}
	})

	t.Run("single_acquire_handoff_and_miss_contention", func(t *testing.T) {
		actor := seedMember(t)
		pool := newSingleSlot(t, db.Cluster.Config("invitations_app"), nil)
		inv := svc.Invitations{DB: pool}
		before := pool.Stat().AcquireCount()
		got, out, err := inv.Create(ctx, actor, uuid.New().String(), "single-acq@example.test")
		check(t, err)
		if got.ID == "" || out != idempotency.OutcomeCreated {
			t.Fatalf("unexpected fresh Create result: (%+v, %q)", got, out)
		}
		if delta := pool.Stat().AcquireCount() - before; delta != 1 {
			t.Fatalf("fresh Create acquired %d times, want 1", delta)
		}

		hold, release := context.WithCancel(ctx)
		defer release()
		var stealDone chan error
		var contended *pgxpool.Pool
		tr := &ownershipTracer{
			onLookupMiss: func() {
				stealDone = make(chan error, 1)
				go func() {
					c, err := contended.Acquire(ctx)
					if err == nil {
						<-hold.Done()
						c.Release()
					}
					stealDone <- err
				}()
			},
		}
		contended = newSingleSlot(t, db.Cluster.Config("invitations_app"), tr)
		inv2 := svc.Invitations{DB: contended}
		got2, out2, err2 := inv2.Create(ctx, actor, uuid.New().String(), "handoff-contended@example.test")
		release()
		if stealDone == nil {
			t.Fatalf("Create returned before the lookup miss hook ran: %v", err2)
		}
		check(t, <-stealDone)
		if err2 != nil || got2.ID == "" || out2 != idempotency.OutcomeCreated {
			t.Fatalf("Create failed under miss contention: (%+v, %q, %v)", got2, out2, err2)
		}
		if got := contended.Stat().AcquireCount(); got != 2 {
			t.Fatalf("expected one acquisition each for Create and the contender, got %d", got)
		}
		if contended.Stat().AcquiredConns() != 0 {
			t.Fatalf("contended handoff leaked %d connections", contended.Stat().AcquiredConns())
		}
	})

	t.Run("busy_pool_local_timeout_vs_work_deadline_cancel_abort_and_lost_commit", func(t *testing.T) {
		actor := seedMember(t)
		pool := newSingleSlot(t, db.Cluster.Config("invitations_app"), nil)
		inv := svc.Invitations{DB: pool}
		logs := logtest.NewCollector(t)

		parseEvents := func(raw, opRef string) []struct {
			Content string `json:"content"`
			Phase   string `json:"phase"`
			Outcome string `json:"outcome"`
			Cause   string `json:"cause"`
			OpRef   string `json:"op_ref"`
		} {
			var out []struct {
				Content string `json:"content"`
				Phase   string `json:"phase"`
				Outcome string `json:"outcome"`
				Cause   string `json:"cause"`
				OpRef   string `json:"op_ref"`
			}
			for line := range strings.Lines(raw) {
				var ev struct {
					Content string `json:"content"`
					Phase   string `json:"phase"`
					Outcome string `json:"outcome"`
					Cause   string `json:"cause"`
					OpRef   string `json:"op_ref"`
				}
				if json.Unmarshal([]byte(line), &ev) == nil && ev.Content == "invitations postgres" && ev.OpRef == opRef {
					out = append(out, ev)
				}
			}
			return out
		}

		held, err := pool.Acquire(ctx)
		check(t, err)
		busyKey := uuid.New().String()
		busyRef := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: busyKey}.Ref()
		beforeBusy := logs.String()
		_, _, busyErr := inv.Create(ctx, actor, busyKey, "busy@example.test")
		if !errors.Is(busyErr, svc.ErrDependencyUnavailable) || errors.Is(busyErr, svc.ErrDependencyTimeout) {
			held.Release()
			t.Fatalf("busy pool returned %v, want ErrDependencyUnavailable only", busyErr)
		}
		busyEv := parseEvents(strings.TrimPrefix(logs.String(), beforeBusy), busyRef)
		if len(busyEv) != 1 || busyEv[0].Phase != "acquire" || busyEv[0].Outcome != "unavailable" || busyEv[0].Cause != "deadline" {
			held.Release()
			t.Fatalf("unexpected busy pool events: %+v", busyEv)
		}

		parentKey := uuid.New().String()
		parentRef := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: parentKey}.Ref()
		beforeParent := logs.String()
		shortCtx, stopShort := context.WithTimeout(ctx, 625*time.Millisecond)
		_, _, parentErr := inv.Create(shortCtx, actor, parentKey, "short@example.test")
		stopShort()
		if !errors.Is(parentErr, svc.ErrDependencyTimeout) || !errors.Is(parentErr, context.DeadlineExceeded) {
			held.Release()
			t.Fatalf("work deadline returned %v, want ErrDependencyTimeout+DeadlineExceeded", parentErr)
		}
		parentEv := parseEvents(strings.TrimPrefix(logs.String(), beforeParent), parentRef)
		if len(parentEv) != 1 || parentEv[0].Phase != "acquire" || parentEv[0].Outcome != "timeout" || parentEv[0].Cause != "deadline" {
			held.Release()
			t.Fatalf("unexpected work deadline events: %+v", parentEv)
		}

		cancelCtx, stopCancel := context.WithCancel(ctx)
		time.AfterFunc(15*time.Millisecond, stopCancel)
		_, _, cancelErr := inv.Create(cancelCtx, actor, uuid.New().String(), "cancel@example.test")
		stopCancel()
		held.Release()
		if !errors.Is(cancelErr, context.Canceled) || pool.Stat().AcquiredConns() != 0 {
			t.Fatalf("canceled acquire returned %v acquired=%d", cancelErr, pool.Stat().AcquiredConns())
		}

		_, err = db.Admin.Exec(ctx, `CREATE FUNCTION app.b1_inv_fault() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				IF NEW.email = 'sql-fail@example.test' THEN
					RAISE EXCEPTION 'synthetic sql lock failure' USING ERRCODE = '55P03';
				END IF;
				IF NEW.email = 'commit-abort@example.test' THEN
					RAISE EXCEPTION 'synthetic commit abort' USING ERRCODE = '40001';
				END IF;
				RETURN NEW;
			END; $$;
			CREATE TRIGGER b1_inv_sql BEFORE INSERT ON app.invitations FOR EACH ROW
				WHEN (NEW.email = 'sql-fail@example.test') EXECUTE FUNCTION app.b1_inv_fault();
			CREATE CONSTRAINT TRIGGER b1_inv_abort AFTER INSERT ON app.invitations DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
				WHEN (NEW.email = 'commit-abort@example.test') EXECUTE FUNCTION app.b1_inv_fault()`)
		check(t, err)
		t.Cleanup(func() {
			_, _ = db.Admin.Exec(context.Background(), `DROP TRIGGER IF EXISTS b1_inv_sql ON app.invitations;
				DROP TRIGGER IF EXISTS b1_inv_abort ON app.invitations;
				DROP FUNCTION IF EXISTS app.b1_inv_fault()`)
		})

		sqlKey := uuid.New().String()
		if _, _, err := inv.Create(ctx, actor, sqlKey, "sql-fail@example.test"); !errors.Is(err, svc.ErrDependencyUnavailable) {
			t.Fatalf("SQL 55P03 returned %v, want ErrDependencyUnavailable", err)
		}
		abortKey := uuid.New().String()
		if _, _, err := inv.Create(ctx, actor, abortKey, "commit-abort@example.test"); !errors.Is(err, postgres.ErrCommitAborted) {
			t.Fatalf("commit 40001 returned %v, want ErrCommitAborted", err)
		}
		var leakedRows int
		check(t, db.Admin.QueryRow(ctx, `SELECT count(*) FROM app.request_receipt WHERE idempotency_key IN ($1,$2)`, sqlKey, abortKey).Scan(&leakedRows))
		if leakedRows != 0 || pool.Stat().AcquiredConns() != 0 {
			t.Fatalf("aborted writes left rows=%d acquired=%d", leakedRows, pool.Stat().AcquiredConns())
		}
		_, err = db.Admin.Exec(ctx, `DROP TRIGGER b1_inv_abort ON app.invitations`)
		check(t, err)
		retried, out, err := inv.Create(ctx, actor, abortKey, "commit-abort@example.test")
		if err != nil || retried.ID == "" || out != idempotency.OutcomeCreated {
			t.Fatalf("retry after confirmed abort failed: (%+v, %q, %v)", retried, out, err)
		}

		gate := db.Cluster.Gate(t, "invitations_app")
		defer gate.Drop()
		gatedPool := newSingleSlot(t, gate.Config, &ownershipTracer{commitHook: gate.Hold})
		gatedInv := svc.Invitations{DB: gatedPool}
		lostKey := uuid.New().String()
		done := make(chan error, 1)
		go func() {
			_, _, err := gatedInv.Create(ctx, actor, lostKey, "lost-commit@example.test")
			done <- err
		}()
		gate.Wait(t)
		var committedID string
		check(t, db.Admin.QueryRow(ctx, `SELECT response->>'id' FROM app.request_receipt WHERE idempotency_key=$1`, lostKey).Scan(&committedID))
		gate.Drop()
		if err := <-done; !errors.Is(err, postgres.ErrCommitUnknown) {
			t.Fatalf("lost commit returned %v, want ErrCommitUnknown", err)
		}
		waitInvPoolIdle(t, gatedPool)
		recovered, recOut, err := inv.Create(ctx, actor, lostKey, "lost-commit@example.test")
		if err != nil || recovered.ID != committedID || recOut != idempotency.OutcomeReplayed {
			t.Fatalf("replay after lost commit got (%+v, %q, %v), want id=%s replayed", recovered, recOut, err, committedID)
		}
	})

	t.Run("revocation_between_lookup_and_write_blocks_creation", func(t *testing.T) {
		actor := seedMember(t)
		revoked := make(chan struct{})
		tr := &ownershipTracer{
			onLookupMiss: func() {
				_, err := db.Admin.Exec(ctx, `UPDATE app.team_members SET can_invite=false WHERE team_id=$1 AND account_id=$2`,
					actor.TenantID, actor.PrincipalID)
				if err == nil {
					close(revoked)
				}
			},
		}
		pool := newSingleSlot(t, db.Cluster.Config("invitations_app"), tr)
		inv := svc.Invitations{DB: pool}
		got, _, err := inv.Create(ctx, actor, uuid.New().String(), "revoked-between@example.test")
		select {
		case <-revoked:
		default:
			t.Fatal("revocation hook between lookup and write did not run")
		}
		if !errors.Is(err, svc.ErrForbidden) || got.ID != "" {
			t.Fatalf("revoked write returned (%+v, %v), want ErrForbidden", got, err)
		}
		var rows int
		check(t, db.Admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.invitations WHERE team_id=$1) + (SELECT count(*) FROM app.request_receipt WHERE tenant_id=$1)`, actor.TenantID).Scan(&rows))
		if rows != 0 || pool.Stat().AcquiredConns() != 0 {
			t.Fatalf("revoked write left rows=%d acquired=%d", rows, pool.Stat().AcquiredConns())
		}
	})

	t.Run("afterconnect_target_and_closed_pool_map_to_unavailable", func(t *testing.T) {
		actor := seedMember(t)
		cfg := db.Cluster.Config("invitations_app")
		cfg.MaxConns = 1
		base, err := postgres.NewPool(ctx, "invitations", cfg)
		check(t, err)
		pCfg := base.Config()
		base.Close()
		pCfg.AfterConnect = func(context.Context, *pgx.Conn) error { return postgres.ErrTarget }
		targetPool, err := pgxpool.NewWithConfig(ctx, pCfg)
		check(t, err)
		defer targetPool.Close()

		invTarget := svc.Invitations{DB: targetPool}
		_, _, targetErr := invTarget.Create(ctx, actor, uuid.New().String(), "target-fail@example.test")
		if !errors.Is(targetErr, svc.ErrDependencyUnavailable) || svc.OperationOutcome(targetErr) != "unavailable" {
			t.Fatalf("AfterConnect ErrTarget returned (%v, outcome=%q), want ErrDependencyUnavailable/unavailable", targetErr, svc.OperationOutcome(targetErr))
		}

		closedPool := newSingleSlot(t, db.Cluster.Config("invitations_app"), nil)
		closedPool.Close()
		invClosed := svc.Invitations{DB: closedPool}
		_, _, closedErr := invClosed.Create(ctx, actor, uuid.New().String(), "closed-pool@example.test")
		if !errors.Is(closedErr, svc.ErrDependencyUnavailable) || svc.OperationOutcome(closedErr) != "unavailable" {
			t.Fatalf("closed pool Create returned (%v, outcome=%q), want ErrDependencyUnavailable/unavailable", closedErr, svc.OperationOutcome(closedErr))
		}
	})
}
