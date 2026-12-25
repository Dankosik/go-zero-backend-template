//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx/logtest"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/examples/invitations/internal/handler"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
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
	logs := logtest.NewCollector(t)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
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
}
