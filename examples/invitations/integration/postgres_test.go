//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/examples/invitations/internal/handler"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/safelog/safelogtest"
)

type invitationTrace struct {
	insert, commit, read time.Time
	pid                  uint32
	expireInsert         bool
	onCommit             func()
	onRollback           func()
}

func (tr *invitationTrace) TraceQueryStart(ctx context.Context, c *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	switch {
	case strings.HasPrefix(q.SQL, "INSERT INTO app.invitations"):
		tr.insert, _ = ctx.Deadline()
		tr.pid = c.PgConn().PID()
	case q.SQL == "commit":
		tr.commit, _ = ctx.Deadline()
		if tr.onCommit != nil {
			tr.onCommit()
		}
	case q.SQL == "rollback":
		if tr.onRollback != nil {
			tr.onRollback()
		}
	case strings.HasPrefix(q.SQL, "SELECT i.id, i.email"):
		tr.read, _ = ctx.Deadline()
	}
	return ctx
}

func (tr *invitationTrace) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryEndData) {
	if tr.expireInsert && !tr.insert.IsZero() && q.CommandTag.Insert() {
		<-ctx.Done()
	}
}

func TestInvitationsDatabase(t *testing.T) {
	site := newSite(t)
	logs := safelogtest.Capture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	base := site.App
	cfg := base.Config()
	cfg.MaxConns = 1
	var trace invitationTrace
	cfg.ConnConfig.Tracer = &trace
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal("traced pool configuration failed")
	}
	defer db.Close()
	inv := svc.Invitations{DB: db}
	if !inv.Ready(ctx) {
		t.Fatal("application login not ready")
	}
	actor := svc.Actor{TenantID: site.team, PrincipalID: site.account}
	const email = "guest@example.test"
	var initial int
	if err := base.QueryRow(ctx, "SELECT count(*) FROM app.invitations").Scan(&initial); err != nil {
		t.Fatal("observer failed")
	}
	create := handler.CreateInvitationHandler(&svc.ServiceContext{
		MaxBytes: 4096, Create: inv.Create,
		Authorize: func(context.Context, svc.Action) (svc.Actor, error) { return actor, nil },
	})
	timeout := func(t *testing.T, budget time.Duration) {
		t.Helper()
		parent, stop := context.WithTimeout(ctx, budget)
		defer stop()
		req := httptest.NewRequestWithContext(parent, "POST", "/v1/invitations", strings.NewReader(`{"email":"guest@example.test"}`))
		req.Header.Set("Content-Type", "application/json")
		key := uuid.New().String()
		req.Header.Set("Idempotency-Key", fmt.Sprintf("%q", key))
		out := httptest.NewRecorder()
		create.ServeHTTP(out, req)
		if out.Code != 504 || parent.Err() != nil {
			t.Fatalf("want HTTP 504 with live parent, got %d (%v)", out.Code, parent.Err())
		}
		var unchanged bool
		if !strings.Contains(out.Body.String(), `"code":"timeout"`) || out.Header().Get("Location") != "" || !trace.commit.IsZero() ||
			base.QueryRow(ctx, `SELECT count(*)=$1 AND NOT EXISTS (SELECT FROM app.request_receipt WHERE idempotency_key=$2)
				FROM app.invitations`, initial, key).Scan(&unchanged) != nil || !unchanged {
			t.Fatal("pre-commit timeout disclosed a result, attempted commit or changed persisted rows")
		}
	}
	t.Run("acquire", func(t *testing.T) {
		lease, err := db.Acquire(ctx)
		if err != nil {
			t.Fatal("could not reserve the only slot")
		}
		defer lease.Release()
		before := db.Stat().CanceledAcquireCount()
		timeout(t, 625*time.Millisecond)
		if db.Stat().CanceledAcquireCount() <= before || !trace.insert.IsZero() {
			t.Fatal("expected blocked acquisition without SQL")
		}
	})
	t.Run("beforeCommit", func(t *testing.T) {
		trace.expireInsert = true
		defer func() { trace.expireInsert = false }()
		timeout(t, 950*time.Millisecond)
		if trace.insert.IsZero() {
			t.Fatal("expected a successful INSERT before expiration")
		}
	})
	t.Run("reserves", func(t *testing.T) {
		trace = invitationTrace{}
		bounded, finish := context.WithTimeout(ctx, 1200*time.Millisecond)
		defer finish()
		end, _ := bounded.Deadline()
		created, outcome, err := inv.Create(bounded, actor, uuid.New().String(), email)
		if err != nil || created.ID == "" || outcome != "created" || trace.commit.Sub(trace.insert) != 550*time.Millisecond || end.Sub(trace.commit) != 50*time.Millisecond {
			t.Fatal("lost the commit or response reserve")
		}
		var reset bool
		if db.QueryRow(ctx, `SELECT pg_backend_pid()=$1 AND current_setting('lock_timeout')='75ms'
   AND current_setting('statement_timeout')='250ms'`, trace.pid).Scan(&reset) != nil || !reset {
			t.Fatal("write timeouts escaped the transaction or the session was lost")
		}
		short, stop := context.WithTimeout(ctx, 300*time.Millisecond)
		defer stop()
		deadline, _ := short.Deadline()
		got, err := inv.Get(short, actor, created.ID)
		if err != nil || got.Email != email || deadline.Sub(trace.read) != 50*time.Millisecond {
			t.Fatal("lost the read response reserve")
		}
		start := time.Now()
		got, err = inv.Get(ctx, actor, created.ID)
		if err != nil || got.ID != created.ID || trace.read.Before(start.Add(450*time.Millisecond)) || trace.read.After(time.Now().Add(450*time.Millisecond)) {
			t.Fatal("read deadline outside its 450ms budget")
		}
	})
	t.Run("readOnly", func(t *testing.T) {
		if _, err := db.Exec(ctx, "SET default_transaction_read_only=on"); err != nil || inv.Ready(ctx) {
			t.Fatal("read-only session admitted a writer")
		}
		if _, err := db.Exec(ctx, "RESET default_transaction_read_only"); err != nil || !inv.Ready(ctx) {
			t.Fatal("writer failed to recover")
		}
	})
	t.Run("phaseDurations", func(t *testing.T) {
		type pgEvent struct {
			Content     string `json:"content"`
			Phase       string `json:"phase"`
			Outcome     string `json:"outcome"`
			Cause       string `json:"cause"`
			OpRef       string `json:"op_ref"`
			Duration    string `json:"duration"`
			EmptyWaitMs int64  `json:"empty_wait_ms"`
		}
		parseEvents := func(raw, opRef string) []pgEvent {
			var out []pgEvent
			for line := range strings.Lines(raw) {
				var ev pgEvent
				if json.Unmarshal([]byte(line), &ev) == nil && ev.Content == "invitations postgres" && ev.OpRef == opRef {
					out = append(out, ev)
				}
			}
			return out
		}
		findPhase := func(t *testing.T, events []pgEvent, phase, wantOutcome string) (pgEvent, time.Duration) {
			t.Helper()
			for _, ev := range events {
				if ev.Phase == phase && ev.Outcome == wantOutcome {
					d, err := time.ParseDuration(ev.Duration)
					if err != nil {
						t.Fatalf("invalid duration %q for %+v: %v", ev.Duration, ev, err)
					}
					return ev, d
				}
			}
			t.Fatalf("missing phase=%s outcome=%s in events %+v", phase, wantOutcome, events)
			return pgEvent{}, 0
		}
		phaseMetricSum := func(t *testing.T, reader *sdkmetric.ManualReader, phase, wantOutcome string) float64 {
			t.Helper()
			var rm metricdata.ResourceMetrics
			check(t, reader.Collect(ctx, &rm))
			var total float64
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					if m.Name != "db_operation_duration_seconds" {
						continue
					}
					hist, ok := m.Data.(metricdata.Histogram[float64])
					if !ok {
						continue
					}
					for _, dp := range hist.DataPoints {
						p, _ := dp.Attributes.Value("db.phase")
						o, _ := dp.Attributes.Value("db.outcome")
						if p.AsString() == phase && o.AsString() == wantOutcome {
							total += dp.Sum
						}
					}
				}
			}
			return total
		}
		withMeter := func(t *testing.T) *sdkmetric.ManualReader {
			t.Helper()
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			prev := otel.GetMeterProvider()
			otel.SetMeterProvider(mp)
			t.Cleanup(func() {
				otel.SetMeterProvider(prev)
				_ = mp.Shutdown(context.Background())
			})
			return reader
		}
		execAdmin := func(t *testing.T, sql string) {
			t.Helper()
			if _, err := site.Admin.Exec(ctx, sql); err != nil {
				t.Fatal(err)
			}
		}

		t.Run("slowWrite", func(t *testing.T) {
			reader := withMeter(t)
			execAdmin(t, `CREATE FUNCTION app.slow_write() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					PERFORM pg_sleep(0.3);
					RETURN NEW;
				END; $$;
				CREATE TRIGGER slow_write BEFORE INSERT ON app.invitations FOR EACH ROW EXECUTE FUNCTION app.slow_write()`)
			t.Cleanup(func() {
				_, _ = site.Admin.Exec(context.Background(), "DROP TRIGGER IF EXISTS slow_write ON app.invitations; DROP FUNCTION IF EXISTS app.slow_write()")
			})
			before := logs.String()
			key := uuid.New().String()
			opRef := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
			bounded, finish := context.WithTimeout(ctx, 1500*time.Millisecond)
			defer finish()
			created, gotOutcome, err := inv.Create(bounded, actor, key, email)
			if err != nil || created.ID == "" || gotOutcome != idempotency.OutcomeCreated {
				t.Fatalf("slow write failed: %+v %q %v", created, gotOutcome, err)
			}
			delta := strings.TrimPrefix(logs.String(), before)
			events := parseEvents(delta, opRef)
			_, writeDur := findPhase(t, events, "write", "ok")
			_, commitDur := findPhase(t, events, "commit", "ok")
			if writeDur < 250*time.Millisecond || commitDur >= 150*time.Millisecond {
				t.Fatalf("expected slow write (>=250ms) and fast commit (<150ms), got write=%v commit=%v", writeDur, commitDur)
			}
			for _, ev := range events {
				if ev.Phase == "acquire" {
					if d, err := time.ParseDuration(ev.Duration); err != nil || d >= 50*time.Millisecond {
						t.Fatalf("unexpected slow acquire during slow write: %+v", ev)
					}
				}
			}
			writeMetric := phaseMetricSum(t, reader, "write", "ok")
			commitMetric := phaseMetricSum(t, reader, "commit", "ok")
			if writeMetric < 0.25 || commitMetric >= 0.15 {
				t.Fatalf("unexpected duration metrics: write=%fs commit=%fs", writeMetric, commitMetric)
			}
		})

		t.Run("slowAcquire", func(t *testing.T) {
			reader := withMeter(t)
			lease, err := db.Acquire(ctx)
			check(t, err)
			released := make(chan struct{})
			time.AfterFunc(25*time.Millisecond, func() {
				lease.Release()
				close(released)
			})
			t.Cleanup(func() { <-released })
			before := logs.String()
			key := uuid.New().String()
			opRef := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
			bounded, finish := context.WithTimeout(ctx, 1500*time.Millisecond)
			defer finish()
			created, gotOutcome, err := inv.Create(bounded, actor, key, email)
			if err != nil || created.ID == "" || gotOutcome != idempotency.OutcomeCreated {
				t.Fatalf("slow acquire failed: %+v %q %v", created, gotOutcome, err)
			}
			delta := strings.TrimPrefix(logs.String(), before)
			events := parseEvents(delta, opRef)
			acqEv, acqDur := findPhase(t, events, "acquire", "ok")
			_, writeDur := findPhase(t, events, "write", "ok")
			_, commitDur := findPhase(t, events, "commit", "ok")
			if acqDur < 10*time.Millisecond || acqEv.EmptyWaitMs <= 0 || writeDur >= 150*time.Millisecond || commitDur >= 150*time.Millisecond {
				t.Fatalf("expected slow acquire only: acquire=%v (empty_wait_ms=%d) write=%v commit=%v", acqDur, acqEv.EmptyWaitMs, writeDur, commitDur)
			}
			if acqMetric := phaseMetricSum(t, reader, "acquire", "ok"); acqMetric < 0.01 {
				t.Fatalf("missing acquire duration metric: %fs", acqMetric)
			}
		})

		t.Run("slowCommit", func(t *testing.T) {
			reader := withMeter(t)
			execAdmin(t, `CREATE FUNCTION app.slow_commit() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					PERFORM pg_sleep(0.25);
					RETURN NULL;
				END; $$;
				CREATE CONSTRAINT TRIGGER slow_commit AFTER INSERT ON app.invitations
				DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.slow_commit()`)
			t.Cleanup(func() {
				_, _ = site.Admin.Exec(context.Background(), "DROP TRIGGER IF EXISTS slow_commit ON app.invitations; DROP FUNCTION IF EXISTS app.slow_commit()")
			})
			before := logs.String()
			key := uuid.New().String()
			opRef := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
			bounded, finish := context.WithTimeout(ctx, 1500*time.Millisecond)
			defer finish()
			created, gotOutcome, err := inv.Create(bounded, actor, key, email)
			if err != nil || created.ID == "" || gotOutcome != idempotency.OutcomeCreated {
				t.Fatalf("slow commit failed: %+v %q %v", created, gotOutcome, err)
			}
			delta := strings.TrimPrefix(logs.String(), before)
			events := parseEvents(delta, opRef)
			_, writeDur := findPhase(t, events, "write", "ok")
			_, commitDur := findPhase(t, events, "commit", "ok")
			if writeDur >= 150*time.Millisecond || commitDur < 200*time.Millisecond {
				t.Fatalf("expected fast write (<150ms) and slow commit (>=200ms), got write=%v commit=%v", writeDur, commitDur)
			}
			writeMetric := phaseMetricSum(t, reader, "write", "ok")
			commitMetric := phaseMetricSum(t, reader, "commit", "ok")
			if writeMetric >= 0.15 || commitMetric < 0.20 {
				t.Fatalf("unexpected duration metrics: write=%fs commit=%fs", writeMetric, commitMetric)
			}
		})

		t.Run("cancelDuringWritePreservesCanceled", func(t *testing.T) {
			execAdmin(t, `CREATE FUNCTION app.slow_cancel_write() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					PERFORM pg_sleep(0.5);
					RETURN NEW;
				END; $$;
				CREATE TRIGGER slow_cancel_write BEFORE INSERT ON app.invitations FOR EACH ROW EXECUTE FUNCTION app.slow_cancel_write()`)
			t.Cleanup(func() {
				_, _ = site.Admin.Exec(context.Background(), "DROP TRIGGER IF EXISTS slow_cancel_write ON app.invitations; DROP FUNCTION IF EXISTS app.slow_cancel_write()")
			})
			before := logs.String()
			key := uuid.New().String()
			opRef := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
			cancelCtx, stop := context.WithCancel(ctx)
			time.AfterFunc(60*time.Millisecond, stop)
			defer stop()
			_, _, err := inv.Create(cancelCtx, actor, key, email)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("want context.Canceled, got %v", err)
			}
			var absent bool
			check(t, site.Admin.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM app.request_receipt WHERE idempotency_key=$1)`, key).Scan(&absent))
			if !absent {
				t.Fatal("canceled write persisted receipt")
			}
			delta := strings.TrimPrefix(logs.String(), before)
			events := parseEvents(delta, opRef)
			findPhase(t, events, "write", "canceled")
		})

		t.Run("commitUnknownTakesPrecedenceOverCancel", func(t *testing.T) {
			execAdmin(t, `CREATE FUNCTION app.slow_cancel_commit() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					PERFORM pg_sleep(0.4);
					RETURN NULL;
				END; $$;
				CREATE CONSTRAINT TRIGGER slow_cancel_commit AFTER INSERT ON app.invitations
				DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.slow_cancel_commit()`)
			t.Cleanup(func() {
				trace.onCommit = nil
				_, _ = site.Admin.Exec(context.Background(), "DROP TRIGGER IF EXISTS slow_cancel_commit ON app.invitations; DROP FUNCTION IF EXISTS app.slow_cancel_commit()")
			})
			before := logs.String()
			key := uuid.New().String()
			opRef := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
			cancelCtx, stop := context.WithCancel(ctx)
			defer stop()
			trace.onCommit = func() {
				time.AfterFunc(60*time.Millisecond, stop)
			}
			_, _, err := inv.Create(cancelCtx, actor, key, email)
			if !errors.Is(err, postgres.ErrCommitUnknown) {
				t.Fatalf("want ErrCommitUnknown, got %v", err)
			}
			delta := strings.TrimPrefix(logs.String(), before)
			events := parseEvents(delta, opRef)
			findPhase(t, events, "write", "ok")
			findPhase(t, events, "commit", "outcome_unknown")
		})

		t.Run("cancelDuringRollbackPreservesWriteError", func(t *testing.T) {
			execAdmin(t, "UPDATE app.team_members SET can_invite=false")
			t.Cleanup(func() {
				trace.onRollback = nil
				_, _ = site.Admin.Exec(context.Background(), "UPDATE app.team_members SET can_invite=true")
			})
			before := logs.String()
			key := uuid.New().String()
			opRef := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
			cancelCtx, stop := context.WithCancel(ctx)
			defer stop()
			canceledInRollback := false
			trace.onRollback = func() {
				canceledInRollback = true
				stop()
			}
			_, _, err := inv.Create(cancelCtx, actor, key, email)
			if !canceledInRollback {
				t.Fatal("rollback hook did not execute")
			}
			if !errors.Is(err, svc.ErrForbidden) {
				t.Fatalf("cancel during rollback overwrote write error: got %v, want ErrForbidden", err)
			}
			delta := strings.TrimPrefix(logs.String(), before)
			events := parseEvents(delta, opRef)
			findPhase(t, events, "write", "denied")
		})
	})

	for _, want := range []struct {
		phase, outcome, cause string
		acquired              int
	}{
		{"acquire", "timeout", "deadline", 1},
		{"before_commit", "timeout", "deadline", 0},
		{"commit", "ok", "none", 0},
		{"read", "ok", "none", 0},
	} {
		found := false
		for line := range strings.Lines(logs.String()) {
			var event struct {
				Content  string `json:"content"`
				Phase    string `json:"phase"`
				Outcome  string `json:"outcome"`
				Cause    string `json:"cause"`
				Max      int    `json:"max"`
				Acquired int    `json:"acquired"`
			}
			if json.Unmarshal([]byte(line), &event) == nil && event.Content == "invitations postgres" &&
				event.Phase == want.phase && event.Outcome == want.outcome && event.Cause == want.cause &&
				event.Max == 1 && event.Acquired == want.acquired {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("missing pool diagnostic %+v", want)
		}
	}

	t.Run("ownership", func(t *testing.T) {
		newSingleSlot := func(t *testing.T, cfg postgres.Config, tr pgx.QueryTracer) *pgxpool.Pool {
			t.Helper()
			cfg.MaxConns = 1
			basePool, err := postgres.NewPool(ctx, "invitations", cfg)
			check(t, err)
			pCfg := basePool.Config()
			basePool.Close()
			pCfg.ConnConfig.Tracer = tr
			pool, err := pgxpool.NewWithConfig(ctx, pCfg)
			check(t, err)
			t.Cleanup(pool.Close)
			return pool
		}
		seedMember := func(t *testing.T) svc.Actor {
			t.Helper()
			a := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
			_, err := site.Admin.Exec(ctx, `INSERT INTO app.team_members (team_id, account_id, active, can_invite, can_read_invitations)
				VALUES ($1, $2, true, true, true)`, a.TenantID, a.PrincipalID)
			check(t, err)
			return a
		}

		t.Run("lookupPanicReleasesSlot", func(t *testing.T) {
			member := seedMember(t)
			tr := &ownershipTracer{}
			cfg := site.Cluster.Config("invitations_app")
			cfg.MaxConns = 1
			basePool, err := postgres.NewPool(ctx, "invitations", cfg)
			check(t, err)
			pCfg := basePool.Config()
			basePool.Close()
			pCfg.ConnConfig.Tracer = tr
			pool, err := pgxpool.NewWithConfig(ctx, pCfg)
			check(t, err)

			invOwn := svc.Invitations{DB: pool}
			key := uuid.New().String()
			_, _, err = invOwn.Create(ctx, member, key, "panic-release@example.test")
			check(t, err)

			tr.mu.Lock()
			tr.panicOnLookup = true
			tr.mu.Unlock()
			var caught any
			func() {
				defer func() { caught = recover() }()
				_, _, _ = invOwn.Create(ctx, member, key, "panic-release@example.test")
			}()
			if caught == nil {
				pool.Close()
				t.Fatal("expected tracer-induced panic during lookup")
			}
			if leaked := pool.Stat().AcquiredConns(); leaked != 0 {
				t.Fatalf("lookup panic leaked %d pool connections", leaked)
			}
			follow, out, err := invOwn.Create(ctx, member, uuid.New().String(), "after-panic@example.test")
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

		t.Run("singleAcquireHandoffAndContention", func(t *testing.T) {
			member := seedMember(t)
			pool := newSingleSlot(t, site.Cluster.Config("invitations_app"), nil)
			invOwn := svc.Invitations{DB: pool}
			before := pool.Stat().AcquireCount()
			got, out, err := invOwn.Create(ctx, member, uuid.New().String(), "single-acq@example.test")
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
			contended = newSingleSlot(t, site.Cluster.Config("invitations_app"), tr)
			got2, out2, err2 := (svc.Invitations{DB: contended}).Create(ctx, member, uuid.New().String(), "handoff-contended@example.test")
			release()
			if stealDone == nil {
				t.Fatalf("Create returned before the lookup miss hook ran: %v", err2)
			}
			check(t, <-stealDone)
			if err2 != nil || got2.ID == "" || out2 != idempotency.OutcomeCreated || contended.Stat().AcquireCount() != 2 || contended.Stat().AcquiredConns() != 0 {
				t.Fatalf("contended Create failed: (%+v, %q, %v) acquires=%d leaked=%d", got2, out2, err2, contended.Stat().AcquireCount(), contended.Stat().AcquiredConns())
			}
		})

		t.Run("busyCancelAbortAndLostCommit", func(t *testing.T) {
			member := seedMember(t)
			pool := newSingleSlot(t, site.Cluster.Config("invitations_app"), nil)
			invOwn := svc.Invitations{DB: pool}

			held, err := pool.Acquire(ctx)
			check(t, err)
			busyKey := uuid.New().String()
			busyRef := idempotency.Scope{TenantID: member.TenantID, PrincipalID: member.PrincipalID, Operation: string(svc.CreateInvitation), Key: busyKey}.Ref()
			beforeBusy := logs.String()
			_, _, busyErr := invOwn.Create(ctx, member, busyKey, "busy@example.test")
			if !errors.Is(busyErr, svc.ErrDependencyUnavailable) || errors.Is(busyErr, svc.ErrDependencyTimeout) {
				held.Release()
				t.Fatalf("busy pool returned %v, want ErrDependencyUnavailable only", busyErr)
			}
			var busyFound bool
			for line := range strings.Lines(strings.TrimPrefix(logs.String(), beforeBusy)) {
				var ev struct {
					Content string `json:"content"`
					Phase   string `json:"phase"`
					Outcome string `json:"outcome"`
					Cause   string `json:"cause"`
					OpRef   string `json:"op_ref"`
				}
				if json.Unmarshal([]byte(line), &ev) == nil && ev.Content == "invitations postgres" && ev.OpRef == busyRef &&
					ev.Phase == "acquire" && ev.Outcome == "unavailable" && ev.Cause == "deadline" {
					busyFound = true
					break
				}
			}
			if !busyFound {
				held.Release()
				t.Fatalf("missing busy pool acquire/unavailable/deadline event for %s", busyRef)
			}

			cancelCtx, stopCancel := context.WithCancel(ctx)
			time.AfterFunc(15*time.Millisecond, stopCancel)
			_, _, cancelErr := invOwn.Create(cancelCtx, member, uuid.New().String(), "cancel@example.test")
			stopCancel()
			held.Release()
			if !errors.Is(cancelErr, context.Canceled) || pool.Stat().AcquiredConns() != 0 {
				t.Fatalf("canceled acquire returned %v acquired=%d", cancelErr, pool.Stat().AcquiredConns())
			}

			_, err = site.Admin.Exec(ctx, `CREATE FUNCTION app.b1_inv_fault() RETURNS trigger LANGUAGE plpgsql AS $$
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
				_, _ = site.Admin.Exec(context.Background(), `DROP TRIGGER IF EXISTS b1_inv_sql ON app.invitations;
					DROP TRIGGER IF EXISTS b1_inv_abort ON app.invitations;
					DROP FUNCTION IF EXISTS app.b1_inv_fault()`)
			})

			sqlKey := uuid.New().String()
			if _, _, err := invOwn.Create(ctx, member, sqlKey, "sql-fail@example.test"); !errors.Is(err, svc.ErrDependencyUnavailable) {
				t.Fatalf("SQL 55P03 returned %v, want ErrDependencyUnavailable", err)
			}
			abortKey := uuid.New().String()
			if _, _, err := invOwn.Create(ctx, member, abortKey, "commit-abort@example.test"); !errors.Is(err, postgres.ErrCommitAborted) {
				t.Fatalf("commit 40001 returned %v, want ErrCommitAborted", err)
			}
			var leakedRows int
			check(t, site.Admin.QueryRow(ctx, `SELECT count(*) FROM app.request_receipt WHERE idempotency_key IN ($1,$2)`, sqlKey, abortKey).Scan(&leakedRows))
			if leakedRows != 0 || pool.Stat().AcquiredConns() != 0 {
				t.Fatalf("aborted writes left rows=%d acquired=%d", leakedRows, pool.Stat().AcquiredConns())
			}
			_, err = site.Admin.Exec(ctx, `DROP TRIGGER b1_inv_abort ON app.invitations`)
			check(t, err)
			retried, out, err := invOwn.Create(ctx, member, abortKey, "commit-abort@example.test")
			if err != nil || retried.ID == "" || out != idempotency.OutcomeCreated {
				t.Fatalf("retry after confirmed abort failed: (%+v, %q, %v)", retried, out, err)
			}

			gate := site.Cluster.Gate(t, "invitations_app")
			defer gate.Drop()
			gatedPool := newSingleSlot(t, gate.Config, &ownershipTracer{commitHook: gate.Hold})
			lostKey := uuid.New().String()
			done := make(chan error, 1)
			go func() {
				_, _, err := (svc.Invitations{DB: gatedPool}).Create(ctx, member, lostKey, "lost-commit@example.test")
				done <- err
			}()
			gate.Wait(t)
			var committedID string
			check(t, site.Admin.QueryRow(ctx, `SELECT response->>'id' FROM app.request_receipt WHERE idempotency_key=$1`, lostKey).Scan(&committedID))
			gate.Drop()
			if err := <-done; !errors.Is(err, postgres.ErrCommitUnknown) {
				t.Fatalf("lost commit returned %v, want ErrCommitUnknown", err)
			}
			waitInvPoolIdle(t, gatedPool)
			recovered, recOut, err := invOwn.Create(ctx, member, lostKey, "lost-commit@example.test")
			if err != nil || recovered.ID != committedID || recOut != idempotency.OutcomeReplayed {
				t.Fatalf("replay after lost commit got (%+v, %q, %v), want id=%s replayed", recovered, recOut, err, committedID)
			}
		})

		t.Run("revocationBetweenLookupAndWrite", func(t *testing.T) {
			member := seedMember(t)
			revoked := make(chan struct{})
			tr := &ownershipTracer{
				onLookupMiss: func() {
					_, err := site.Admin.Exec(ctx, `UPDATE app.team_members SET can_invite=false WHERE team_id=$1 AND account_id=$2`,
						member.TenantID, member.PrincipalID)
					if err == nil {
						close(revoked)
					}
				},
			}
			pool := newSingleSlot(t, site.Cluster.Config("invitations_app"), tr)
			got, _, err := (svc.Invitations{DB: pool}).Create(ctx, member, uuid.New().String(), "revoked-between@example.test")
			select {
			case <-revoked:
			default:
				t.Fatal("revocation hook between lookup and write did not run")
			}
			if !errors.Is(err, svc.ErrForbidden) || got.ID != "" {
				t.Fatalf("revoked write returned (%+v, %v), want ErrForbidden", got, err)
			}
			var rows int
			check(t, site.Admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.invitations WHERE team_id=$1) + (SELECT count(*) FROM app.request_receipt WHERE tenant_id=$1)`, member.TenantID).Scan(&rows))
			if rows != 0 || pool.Stat().AcquiredConns() != 0 {
				t.Fatalf("revoked write left rows=%d acquired=%d", rows, pool.Stat().AcquiredConns())
			}
		})

		t.Run("afterConnectTargetAndClosedPool", func(t *testing.T) {
			member := seedMember(t)
			cfg := site.Cluster.Config("invitations_app")
			cfg.MaxConns = 1
			basePool, err := postgres.NewPool(ctx, "invitations", cfg)
			check(t, err)
			pCfg := basePool.Config()
			basePool.Close()
			pCfg.AfterConnect = func(context.Context, *pgx.Conn) error { return postgres.ErrTarget }
			targetPool, err := pgxpool.NewWithConfig(ctx, pCfg)
			check(t, err)
			defer targetPool.Close()

			_, _, targetErr := (svc.Invitations{DB: targetPool}).Create(ctx, member, uuid.New().String(), "target-fail@example.test")
			if !errors.Is(targetErr, svc.ErrDependencyUnavailable) || svc.OperationOutcome(targetErr) != "unavailable" {
				t.Fatalf("AfterConnect ErrTarget returned (%v, outcome=%q), want ErrDependencyUnavailable/unavailable", targetErr, svc.OperationOutcome(targetErr))
			}

			closedPool := newSingleSlot(t, site.Cluster.Config("invitations_app"), nil)
			closedPool.Close()
			_, _, closedErr := (svc.Invitations{DB: closedPool}).Create(ctx, member, uuid.New().String(), "closed-pool@example.test")
			if !errors.Is(closedErr, svc.ErrDependencyUnavailable) || svc.OperationOutcome(closedErr) != "unavailable" {
				t.Fatalf("closed pool Create returned (%v, outcome=%q), want ErrDependencyUnavailable/unavailable", closedErr, svc.OperationOutcome(closedErr))
			}
		})

		t.Run("acquireDiagnosticPanicReleasesSlot", func(t *testing.T) {
			cfg := site.Cluster.Config("invitations_app")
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
	})
}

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
	waitCtx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	pending := errors.New("connections still acquired")
	if got, err := backoff.Retry(waitCtx, func() (int32, error) {
		if got := pool.Stat().AcquiredConns(); got != 0 {
			return got, pending
		}
		return 0, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(5*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("pool leaked %d acquired connections", got)
	}
}
