//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/examples/invitations/internal/handler"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

type invitationTrace struct {
	mu           sync.Mutex
	insert       time.Time
	commit       time.Time
	read         time.Time
	pid          uint32
	expireInsert bool
	onCommit     func()
	onRollback   func()
}

func (tr *invitationTrace) reset() {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.insert = time.Time{}
	tr.commit = time.Time{}
	tr.read = time.Time{}
	tr.pid = 0
}

func (tr *invitationTrace) setExpireInsert(v bool) {
	tr.mu.Lock()
	tr.expireInsert = v
	tr.mu.Unlock()
}

func (tr *invitationTrace) setOnRollback(fn func()) {
	tr.mu.Lock()
	tr.onRollback = fn
	tr.mu.Unlock()
}

type traceSnapshot struct {
	insert time.Time
	commit time.Time
	read   time.Time
	pid    uint32
}

func (tr *invitationTrace) snapshot() traceSnapshot {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return traceSnapshot{
		insert: tr.insert,
		commit: tr.commit,
		read:   tr.read,
		pid:    tr.pid,
	}
}

func (tr *invitationTrace) TraceQueryStart(ctx context.Context, c *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	var fn func()
	tr.mu.Lock()
	switch {
	case strings.HasPrefix(q.SQL, "INSERT INTO app.invitations"):
		tr.insert, _ = ctx.Deadline()
		tr.pid = c.PgConn().PID()
	case q.SQL == "commit":
		tr.commit, _ = ctx.Deadline()
		fn = tr.onCommit
	case q.SQL == "rollback":
		fn = tr.onRollback
	case strings.HasPrefix(q.SQL, "SELECT i.id, i.email"):
		tr.read, _ = ctx.Deadline()
	}
	tr.mu.Unlock()
	if fn != nil {
		fn()
	}
	return ctx
}

func (tr *invitationTrace) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryEndData) {
	tr.mu.Lock()
	shouldBlock := tr.expireInsert && !tr.insert.IsZero() && q.CommandTag.Insert()
	tr.mu.Unlock()
	if shouldBlock {
		<-ctx.Done()
	}
}

type acquireNotifyContext struct {
	context.Context
	onEnter func()
}

func (c acquireNotifyContext) Done() <-chan struct{} {
	c.onEnter()
	return c.Context.Done()
}

type pgDiagnosticEvent struct {
	Msg         string `json:"msg"`
	Phase       string `json:"phase"`
	Outcome     string `json:"outcome"`
	Cause       string `json:"cause"`
	OpRef       string `json:"op_ref"`
	Duration    int64  `json:"duration"`
	EmptyWaitMs int64  `json:"empty_wait_ms"`
	Max         int    `json:"max"`
	Acquired    int    `json:"acquired"`
}

type invitationsDBSuite struct {
	site  *invitationSite
	logs  *probe.SyncBuffer
	base  *pgxpool.Pool
	db    *pgxpool.Pool
	trace *invitationTrace
	inv   svc.Invitations
	actor svc.Actor
}

func newInvitationsDBSuite(t *testing.T) *invitationsDBSuite {
	t.Helper()
	site := newSite(t)
	logs := captureLogs(t)
	base := site.App
	cfg := base.Config()
	cfg.MaxConns = 1
	trace := &invitationTrace{}
	cfg.ConnConfig.Tracer = trace
	db, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal("traced pool configuration failed")
	}
	t.Cleanup(db.Close)
	inv := svc.Invitations{DB: db}
	if err := inv.CheckStoreAccess(t.Context()); err != nil {
		t.Fatal("application login not ready")
	}
	return &invitationsDBSuite{
		site:  site,
		logs:  logs,
		base:  base,
		db:    db,
		trace: trace,
		inv:   inv,
		actor: svc.Actor{TenantID: site.team, PrincipalID: site.account},
	}
}

func newSingleSlot(t *testing.T, cfg postgres.Config, tr pgx.QueryTracer) *pgxpool.Pool {
	t.Helper()
	cfg.MaxConns = 1
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	basePool, err := postgres.NewPool(ctx, "invitations", cfg)
	check(t, err)
	pCfg := basePool.Config()
	basePool.Close()
	pCfg.ConnConfig.Tracer = tr
	pool, err := pgxpool.NewWithConfig(t.Context(), pCfg)
	check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func (s *invitationsDBSuite) seedMember(t *testing.T) svc.Actor {
	t.Helper()
	a := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
	_, err := s.site.Admin.Exec(t.Context(), `INSERT INTO app.team_members (team_id, account_id, active, can_invite, can_read_invitations)
		VALUES ($1, $2, true, true, true)`, a.TenantID, a.PrincipalID)
	check(t, err)
	return a
}

func (s *invitationsDBSuite) execAdmin(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := s.site.Admin.Exec(t.Context(), sql, args...)
	check(t, err)
}

func (s *invitationsDBSuite) cleanupAdmin(t *testing.T, sql string, args ...any) {
	t.Helper()
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		if _, err := s.site.Admin.Exec(cleanCtx, sql, args...); err != nil {
			t.Errorf("restore invitations database: %v", err)
		}
	})
}

func (s *invitationsDBSuite) expectTimeout(t *testing.T, budget time.Duration) {
	t.Helper()
	ctx := t.Context()
	initial := s.site.countNow(t)
	s.trace.reset()
	create := http.NewServeMux()
	handler.Mount(create, &svc.ServiceContext{
		MaxBytes: 4096, Create: s.inv.Create,
		Authorize: func(context.Context, svc.Action) (svc.Actor, error) { return s.actor, nil },
	})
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
	snap := s.trace.snapshot()
	var unchanged bool
	if !strings.Contains(out.Body.String(), `"code":"timeout"`) || out.Header().Get("Location") != "" || !snap.commit.IsZero() ||
		s.base.QueryRow(ctx, `SELECT count(*)=$1 AND NOT EXISTS (SELECT FROM app.request_receipt WHERE idempotency_key=$2)
			FROM app.invitations`, initial, key).Scan(&unchanged) != nil || !unchanged {
		t.Fatal("pre-commit timeout disclosed a result, attempted commit or changed persisted rows")
	}
}

func parsePGDiagnosticEvents(raw, opRef string) []pgDiagnosticEvent {
	var out []pgDiagnosticEvent
	for line := range strings.Lines(raw) {
		var ev pgDiagnosticEvent
		if json.Unmarshal([]byte(line), &ev) == nil && ev.Msg == "invitations postgres" && (opRef == "" || ev.OpRef == opRef) {
			out = append(out, ev)
		}
	}
	return out
}

func assertPoolDiagnostic(t *testing.T, raw, phase, outcome, cause string, maxConns, acquired int) {
	t.Helper()
	for _, ev := range parsePGDiagnosticEvents(raw, "") {
		if ev.Phase == phase && ev.Outcome == outcome && ev.Cause == cause &&
			ev.Max == maxConns && ev.Acquired == acquired {
			return
		}
	}
	t.Fatalf("missing pool diagnostic phase=%s outcome=%s cause=%s max=%d acquired=%d", phase, outcome, cause, maxConns, acquired)
}

func findPGPhase(t *testing.T, events []pgDiagnosticEvent, phase, wantOutcome string) (pgDiagnosticEvent, time.Duration) {
	t.Helper()
	for _, ev := range events {
		if ev.Phase == phase && ev.Outcome == wantOutcome {
			return ev, time.Duration(ev.Duration)
		}
	}
	t.Fatalf("missing phase=%s outcome=%s in events %+v", phase, wantOutcome, events)
	return pgDiagnosticEvent{}, 0
}

func dbPhaseMetricSum(t *testing.T, reader *sdkmetric.ManualReader, phase, wantOutcome string) float64 {
	t.Helper()
	metrics := oteltest.CollectMetrics(t, reader)
	m, ok := metrics["db_operation_duration_seconds"]
	if !ok {
		return 0
	}
	hist, ok := m.Data.(metricdata.Histogram[float64])
	if !ok {
		return 0
	}
	var total float64
	for _, dp := range hist.DataPoints {
		p, _ := dp.Attributes.Value("db.phase")
		o, _ := dp.Attributes.Value("db.outcome")
		if p.AsString() == phase && o.AsString() == wantOutcome {
			total += dp.Sum
		}
	}
	return total
}

func TestInvitationsDatabase(t *testing.T) {
	s := newInvitationsDBSuite(t)
	t.Run("acquire", s.testAcquire)
	t.Run("beforeCommit", s.testBeforeCommit)
	t.Run("reserves", s.testReserves)
	t.Run("readOnly", s.testReadOnly)
	t.Run("mailSourceDiagnostics", s.testMailSourceDiagnostics)
	t.Run("phaseDurations", s.testPhaseDurations)
	t.Run("ownership", s.testOwnership)
}

func (s *invitationsDBSuite) testMailSourceDiagnostics(t *testing.T) {
	s.site.exec(t, "REVOKE SELECT (email) ON app.invitations FROM invitations_app")
	s.cleanupAdmin(t, "GRANT SELECT (email) ON app.invitations TO invitations_app")
	before := s.logs.String()
	err := s.inv.CheckMailSource(t.Context())
	_, readErr := s.inv.MailSource(t.Context(), uuid.NewV7().String())
	s.site.exec(t, "GRANT SELECT (email) ON app.invitations TO invitations_app")
	if !errors.Is(readErr, svc.ErrDependencyUnavailable) || errors.Is(readErr, svc.ErrSourceUnavailable) {
		t.Fatalf("mail data read = %v, want database dependency failure", readErr)
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != "42501" {
		t.Fatalf("mail source access error = %v", err)
	}
	assertPoolDiagnostic(t, strings.TrimPrefix(s.logs.String(), before), "ready", "unavailable", "42501", 1, 0)
	before = s.logs.String()
	check(t, s.inv.CheckMailSource(t.Context()))
	assertPoolDiagnostic(t, strings.TrimPrefix(s.logs.String(), before), "ready", "ok", "none", 1, 0)
}

func (s *invitationsDBSuite) testAcquire(t *testing.T) {
	lease, err := s.db.Acquire(t.Context())
	if err != nil {
		t.Fatal("could not reserve the only slot")
	}
	defer lease.Release()
	beforeLogs := s.logs.String()
	before := s.db.Stat().CanceledAcquireCount()
	s.expectTimeout(t, 625*time.Millisecond)
	if s.db.Stat().CanceledAcquireCount() <= before || !s.trace.snapshot().insert.IsZero() {
		t.Fatal("expected blocked acquisition without SQL")
	}
	assertPoolDiagnostic(t, strings.TrimPrefix(s.logs.String(), beforeLogs), "acquire", "timeout", "deadline", 1, 1)
}

func (s *invitationsDBSuite) testBeforeCommit(t *testing.T) {
	beforeLogs := s.logs.String()
	s.trace.setExpireInsert(true)
	defer s.trace.setExpireInsert(false)
	s.expectTimeout(t, 950*time.Millisecond)
	if s.trace.snapshot().insert.IsZero() {
		t.Fatal("expected a successful INSERT before expiration")
	}
	assertPoolDiagnostic(t, strings.TrimPrefix(s.logs.String(), beforeLogs), "before_commit", "timeout", "deadline", 1, 0)
}

func (s *invitationsDBSuite) testReserves(t *testing.T) {
	const recipient = "guest@example.test"
	ctx := t.Context()
	beforeLogs := s.logs.String()
	s.trace.reset()
	bounded, finish := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer finish()
	end, _ := bounded.Deadline()
	created, outcome, err := s.inv.Create(bounded, s.actor, uuid.New().String(), recipient)
	snap := s.trace.snapshot()
	if err != nil || created.ID == "" || outcome != "created" || snap.commit.Sub(snap.insert) != 550*time.Millisecond || end.Sub(snap.commit) != 50*time.Millisecond {
		t.Fatal("lost the commit or response reserve")
	}
	var reset bool
	if s.db.QueryRow(ctx, `SELECT pg_backend_pid()=$1 AND current_setting('lock_timeout')='75ms'
   AND current_setting('statement_timeout')='250ms'`, snap.pid).Scan(&reset) != nil || !reset {
		t.Fatal("write timeouts escaped the transaction or the session was lost")
	}
	short, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	defer stop()
	deadline, _ := short.Deadline()
	got, err := s.inv.Get(short, s.actor, created.ID)
	if err != nil || got.Email != recipient || deadline.Sub(s.trace.snapshot().read) != 50*time.Millisecond {
		t.Fatal("lost the read response reserve")
	}
	start := time.Now()
	got, err = s.inv.Get(ctx, s.actor, created.ID)
	readAt := s.trace.snapshot().read
	if err != nil || got.ID != created.ID || readAt.Before(start.Add(450*time.Millisecond)) || readAt.After(time.Now().Add(450*time.Millisecond)) {
		t.Fatal("read deadline outside its 450ms budget")
	}
	delta := strings.TrimPrefix(s.logs.String(), beforeLogs)
	assertPoolDiagnostic(t, delta, "commit", "ok", "none", 1, 0)
	assertPoolDiagnostic(t, delta, "read", "ok", "none", 1, 0)
}

func (s *invitationsDBSuite) testReadOnly(t *testing.T) {
	ctx := t.Context()
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		if _, err := s.db.Exec(cleanCtx, "RESET default_transaction_read_only"); err != nil {
			t.Errorf("restore writable connection: %v", err)
		}
	}()
	if _, err := s.db.Exec(ctx, "SET default_transaction_read_only=on"); err != nil || s.inv.CheckStoreAccess(ctx) == nil {
		t.Fatal("read-only session admitted a writer")
	}
	if _, err := s.db.Exec(ctx, "RESET default_transaction_read_only"); err != nil || s.inv.CheckStoreAccess(ctx) != nil {
		t.Fatal("writer failed to recover")
	}
}

func (s *invitationsDBSuite) testPhaseDurations(t *testing.T) {
	const recipient = "guest@example.test"

	t.Run("slowWrite", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		s.execAdmin(t, `CREATE FUNCTION app.slow_write() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				PERFORM pg_sleep(0.3);
				RETURN NEW;
			END; $$;
			CREATE TRIGGER slow_write BEFORE INSERT ON app.invitations FOR EACH ROW EXECUTE FUNCTION app.slow_write()`)
		s.cleanupAdmin(t, "DROP TRIGGER IF EXISTS slow_write ON app.invitations; DROP FUNCTION IF EXISTS app.slow_write()")
		before := s.logs.String()
		key := uuid.New().String()
		opRef := idempotency.Scope{TenantID: s.actor.TenantID, PrincipalID: s.actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
		bounded, finish := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer finish()
		created, gotOutcome, err := s.inv.Create(bounded, s.actor, key, recipient)
		if err != nil || created.ID == "" || gotOutcome != idempotency.OutcomeCreated {
			t.Fatalf("slow write failed: %+v %q %v", created, gotOutcome, err)
		}
		delta := strings.TrimPrefix(s.logs.String(), before)
		events := parsePGDiagnosticEvents(delta, opRef)
		_, writeDur := findPGPhase(t, events, "write", "ok")
		_, commitDur := findPGPhase(t, events, "commit", "ok")
		if writeDur < 250*time.Millisecond || commitDur >= 150*time.Millisecond {
			t.Fatalf("expected slow write (>=250ms) and fast commit (<150ms), got write=%v commit=%v", writeDur, commitDur)
		}
		for _, ev := range events {
			if ev.Phase == "acquire" {
				if time.Duration(ev.Duration) >= 50*time.Millisecond {
					t.Fatalf("unexpected slow acquire during slow write: %+v", ev)
				}
			}
		}
		writeMetric := dbPhaseMetricSum(t, reader, "write", "ok")
		commitMetric := dbPhaseMetricSum(t, reader, "commit", "ok")
		if writeMetric < 0.25 || commitMetric >= 0.15 {
			t.Fatalf("unexpected duration metrics: write=%fs commit=%fs", writeMetric, commitMetric)
		}
	})

	t.Run("slowAcquire", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		lease, err := s.db.Acquire(t.Context())
		check(t, err)
		releaseLease := sync.OnceFunc(lease.Release)
		defer releaseLease()

		bounded, finish := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer finish()
		entered := make(chan struct{})
		signalEntered := sync.OnceFunc(func() { close(entered) })
		var wg sync.WaitGroup
		wg.Go(func() {
			select {
			case <-entered:
			case <-bounded.Done():
				releaseLease()
				return
			}
			timer := time.NewTimer(20 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-bounded.Done():
			}
			releaseLease()
		})
		defer func() {
			finish()
			releaseLease()
			wg.Wait()
		}()

		before := s.logs.String()
		key := uuid.New().String()
		opRef := idempotency.Scope{TenantID: s.actor.TenantID, PrincipalID: s.actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
		created, gotOutcome, err := s.inv.Create(acquireNotifyContext{Context: bounded, onEnter: signalEntered}, s.actor, key, recipient)
		wg.Wait()
		if err != nil || created.ID == "" || gotOutcome != idempotency.OutcomeCreated {
			t.Fatalf("slow acquire failed: %+v %q %v", created, gotOutcome, err)
		}
		delta := strings.TrimPrefix(s.logs.String(), before)
		events := parsePGDiagnosticEvents(delta, opRef)
		acqEv, acqDur := findPGPhase(t, events, "acquire", "ok")
		_, writeDur := findPGPhase(t, events, "write", "ok")
		_, commitDur := findPGPhase(t, events, "commit", "ok")
		if acqDur < 10*time.Millisecond || acqEv.EmptyWaitMs <= 0 || writeDur >= 150*time.Millisecond || commitDur >= 150*time.Millisecond {
			t.Fatalf("expected slow acquire only: acquire=%v (empty_wait_ms=%d) write=%v commit=%v", acqDur, acqEv.EmptyWaitMs, writeDur, commitDur)
		}
		if acqMetric := dbPhaseMetricSum(t, reader, "acquire", "ok"); acqMetric < 0.01 {
			t.Fatalf("missing acquire duration metric: %fs", acqMetric)
		}
	})

	t.Run("slowCommit", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		s.execAdmin(t, `CREATE FUNCTION app.slow_commit() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				PERFORM pg_sleep(0.25);
				RETURN NULL;
			END; $$;
			CREATE CONSTRAINT TRIGGER slow_commit AFTER INSERT ON app.invitations
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.slow_commit()`)
		s.cleanupAdmin(t, "DROP TRIGGER IF EXISTS slow_commit ON app.invitations; DROP FUNCTION IF EXISTS app.slow_commit()")
		before := s.logs.String()
		key := uuid.New().String()
		opRef := idempotency.Scope{TenantID: s.actor.TenantID, PrincipalID: s.actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
		bounded, finish := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer finish()
		created, gotOutcome, err := s.inv.Create(bounded, s.actor, key, recipient)
		if err != nil || created.ID == "" || gotOutcome != idempotency.OutcomeCreated {
			t.Fatalf("slow commit failed: %+v %q %v", created, gotOutcome, err)
		}
		delta := strings.TrimPrefix(s.logs.String(), before)
		events := parsePGDiagnosticEvents(delta, opRef)
		_, writeDur := findPGPhase(t, events, "write", "ok")
		_, commitDur := findPGPhase(t, events, "commit", "ok")
		if writeDur >= 150*time.Millisecond || commitDur < 200*time.Millisecond {
			t.Fatalf("expected fast write (<150ms) and slow commit (>=200ms), got write=%v commit=%v", writeDur, commitDur)
		}
		writeMetric := dbPhaseMetricSum(t, reader, "write", "ok")
		commitMetric := dbPhaseMetricSum(t, reader, "commit", "ok")
		if writeMetric >= 0.15 || commitMetric < 0.20 {
			t.Fatalf("unexpected duration metrics: write=%fs commit=%fs", writeMetric, commitMetric)
		}
	})

	t.Run("cancelDuringWritePreservesCanceled", func(t *testing.T) {
		const lockKey = 71001
		s.execAdmin(t, `CREATE FUNCTION app.block_cancel_write() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				PERFORM pg_advisory_xact_lock(71001);
				RETURN NEW;
			END; $$;
			CREATE TRIGGER block_cancel_write BEFORE INSERT ON app.invitations FOR EACH ROW EXECUTE FUNCTION app.block_cancel_write()`)
		s.cleanupAdmin(t, "DROP TRIGGER IF EXISTS block_cancel_write ON app.invitations; DROP FUNCTION IF EXISTS app.block_cancel_write()")

		lockConn := connectConn(t, s.site.Cluster.AdminDSN("invitations"))
		_, err := lockConn.Exec(t.Context(), "SELECT pg_advisory_lock($1)", lockKey)
		check(t, err)
		unlock := sync.OnceFunc(func() {
			cleanCtx, cancel := cleanupCtx(t)
			defer cancel()
			_, _ = lockConn.Exec(cleanCtx, "SELECT pg_advisory_unlock($1)", lockKey)
		})
		defer unlock()

		before := s.logs.String()
		key := uuid.New().String()
		opRef := idempotency.Scope{TenantID: s.actor.TenantID, PrincipalID: s.actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
		cancelCtx, stop := context.WithCancel(t.Context())
		var createErr error
		var wg sync.WaitGroup
		wg.Go(func() {
			_, _, createErr = s.inv.Create(cancelCtx, s.actor, key, recipient)
		})
		defer func() {
			stop()
			unlock()
			wg.Wait()
		}()

		pgtest.AwaitSQL(t, lockConn, 3*time.Second, 10*time.Millisecond,
			"SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND objid=$1 AND NOT granted)", lockKey)
		stop()
		wg.Wait()
		unlock()

		if !errors.Is(createErr, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", createErr)
		}
		var absent bool
		check(t, s.site.Admin.QueryRow(t.Context(), `SELECT NOT EXISTS(SELECT FROM app.request_receipt WHERE idempotency_key=$1)`, key).Scan(&absent))
		if !absent {
			t.Fatal("canceled write persisted receipt")
		}
		delta := strings.TrimPrefix(s.logs.String(), before)
		events := parsePGDiagnosticEvents(delta, opRef)
		findPGPhase(t, events, "write", "canceled")
	})

	t.Run("commitUnknownTakesPrecedenceOverCancel", func(t *testing.T) {
		const lockKey = 71002
		s.execAdmin(t, `CREATE FUNCTION app.block_cancel_commit() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				PERFORM pg_advisory_xact_lock(71002);
				RETURN NULL;
			END; $$;
			CREATE CONSTRAINT TRIGGER block_cancel_commit AFTER INSERT ON app.invitations
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.block_cancel_commit()`)
		s.cleanupAdmin(t, "DROP TRIGGER IF EXISTS block_cancel_commit ON app.invitations; DROP FUNCTION IF EXISTS app.block_cancel_commit()")

		lockConn := connectConn(t, s.site.Cluster.AdminDSN("invitations"))
		_, err := lockConn.Exec(t.Context(), "SELECT pg_advisory_lock($1)", lockKey)
		check(t, err)
		unlock := sync.OnceFunc(func() {
			cleanCtx, cancel := cleanupCtx(t)
			defer cancel()
			_, _ = lockConn.Exec(cleanCtx, "SELECT pg_advisory_unlock($1)", lockKey)
		})
		defer unlock()

		before := s.logs.String()
		key := uuid.New().String()
		opRef := idempotency.Scope{TenantID: s.actor.TenantID, PrincipalID: s.actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
		cancelCtx, stop := context.WithCancel(t.Context())
		var createErr error
		var wg sync.WaitGroup
		wg.Go(func() {
			_, _, createErr = s.inv.Create(cancelCtx, s.actor, key, recipient)
		})
		defer func() {
			stop()
			unlock()
			wg.Wait()
		}()

		pgtest.AwaitSQL(t, lockConn, 3*time.Second, 10*time.Millisecond,
			"SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND objid=$1 AND NOT granted)", lockKey)
		stop()
		wg.Wait()
		unlock()

		if !errors.Is(createErr, postgres.ErrCommitUnknown) {
			t.Fatalf("want ErrCommitUnknown, got %v", createErr)
		}
		delta := strings.TrimPrefix(s.logs.String(), before)
		events := parsePGDiagnosticEvents(delta, opRef)
		findPGPhase(t, events, "write", "ok")
		findPGPhase(t, events, "commit", "outcome_unknown")
	})

	t.Run("cancelDuringRollbackPreservesWriteError", func(t *testing.T) {
		s.execAdmin(t, "UPDATE app.team_members SET can_invite=false")
		t.Cleanup(func() {
			s.trace.setOnRollback(nil)
		})
		s.cleanupAdmin(t, "UPDATE app.team_members SET can_invite=true")
		before := s.logs.String()
		key := uuid.New().String()
		opRef := idempotency.Scope{TenantID: s.actor.TenantID, PrincipalID: s.actor.PrincipalID, Operation: string(svc.CreateInvitation), Key: key}.Ref()
		cancelCtx, stop := context.WithCancel(t.Context())
		defer stop()
		var canceledInRollback atomic.Bool
		s.trace.setOnRollback(func() {
			canceledInRollback.Store(true)
			stop()
		})
		_, _, err := s.inv.Create(cancelCtx, s.actor, key, recipient)
		if !canceledInRollback.Load() {
			t.Fatal("rollback hook did not execute")
		}
		if !errors.Is(err, svc.ErrForbidden) {
			t.Fatalf("cancel during rollback overwrote write error: got %v, want ErrForbidden", err)
		}
		delta := strings.TrimPrefix(s.logs.String(), before)
		events := parsePGDiagnosticEvents(delta, opRef)
		findPGPhase(t, events, "write", "denied")
	})
}

func (s *invitationsDBSuite) testOwnership(t *testing.T) {
	t.Run("lookupPanicReleasesSlot", s.testLookupPanicReleasesSlot)
	t.Run("singleAcquireHandoffAndContention", s.testSingleAcquireHandoffAndContention)
	t.Run("busyCancelAbortAndLostCommit", s.testBusyCancelAbortAndLostCommit)
	t.Run("revocationBetweenLookupAndWrite", s.testRevocationBetweenLookupAndWrite)
	t.Run("afterConnectTargetAndClosedPool", s.testAfterConnectTargetAndClosedPool)
	t.Run("acquireDiagnosticPanicReleasesSlot", s.testAcquireDiagnosticPanicReleasesSlot)
}

func (s *invitationsDBSuite) testLookupPanicReleasesSlot(t *testing.T) {
	ctx := t.Context()
	member := s.seedMember(t)
	tr := &ownershipTracer{}
	cfg := s.site.Cluster.Config("invitations_app")
	cfg.MaxConns = 1
	openCtx, openCancel := context.WithTimeout(ctx, 10*time.Second)
	defer openCancel()
	basePool, err := postgres.NewPool(openCtx, "invitations", cfg)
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
	var closeWG sync.WaitGroup
	closeWG.Go(func() {
		pool.Close()
		close(closed)
	})
	select {
	case <-closed:
		closeWG.Wait()
	case <-time.After(500 * time.Millisecond):
		t.Fatal("pool.Close hung after lookup panic")
	}
}

func (s *invitationsDBSuite) testSingleAcquireHandoffAndContention(t *testing.T) {
	ctx := t.Context()
	member := s.seedMember(t)
	pool := newSingleSlot(t, s.site.Cluster.Config("invitations_app"), nil)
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
	stealDone := make(chan error, 1)
	var stealStarted atomic.Bool
	var stealWG sync.WaitGroup
	var contended *pgxpool.Pool
	tr := &ownershipTracer{
		onLookupMiss: func() {
			stealStarted.Store(true)
			stealWG.Go(func() {
				c, acqErr := contended.Acquire(ctx)
				if acqErr == nil {
					<-hold.Done()
					c.Release()
				}
				stealDone <- acqErr
			})
		},
	}
	contended = newSingleSlot(t, s.site.Cluster.Config("invitations_app"), tr)
	defer func() {
		release()
		stealWG.Wait()
	}()
	got2, out2, err2 := (svc.Invitations{DB: contended}).Create(ctx, member, uuid.New().String(), "handoff-contended@example.test")
	release()
	stealWG.Wait()
	if !stealStarted.Load() {
		t.Fatalf("Create returned before the lookup miss hook ran: %v", err2)
	}
	check(t, <-stealDone)
	if err2 != nil || got2.ID == "" || out2 != idempotency.OutcomeCreated || contended.Stat().AcquireCount() != 2 || contended.Stat().AcquiredConns() != 0 {
		t.Fatalf("contended Create failed: (%+v, %q, %v) acquires=%d leaked=%d", got2, out2, err2, contended.Stat().AcquireCount(), contended.Stat().AcquiredConns())
	}
}

func (s *invitationsDBSuite) testBusyCancelAbortAndLostCommit(t *testing.T) {
	ctx := t.Context()
	member := s.seedMember(t)
	pool := newSingleSlot(t, s.site.Cluster.Config("invitations_app"), nil)
	invOwn := svc.Invitations{DB: pool}

	held, err := pool.Acquire(ctx)
	check(t, err)
	releaseHeld := sync.OnceFunc(held.Release)
	defer releaseHeld()

	busyKey := uuid.New().String()
	busyRef := idempotency.Scope{TenantID: member.TenantID, PrincipalID: member.PrincipalID, Operation: string(svc.CreateInvitation), Key: busyKey}.Ref()
	beforeBusy := s.logs.String()
	_, _, busyErr := invOwn.Create(ctx, member, busyKey, "busy@example.test")
	if !errors.Is(busyErr, svc.ErrDependencyUnavailable) || errors.Is(busyErr, svc.ErrDependencyTimeout) {
		t.Fatalf("busy pool returned %v, want ErrDependencyUnavailable only", busyErr)
	}
	var busyFound bool
	for _, ev := range parsePGDiagnosticEvents(strings.TrimPrefix(s.logs.String(), beforeBusy), busyRef) {
		if ev.Phase == "acquire" && ev.Outcome == "unavailable" && ev.Cause == "deadline" {
			busyFound = true
			break
		}
	}
	if !busyFound {
		t.Fatalf("missing busy pool acquire/unavailable/deadline event for %s", busyRef)
	}

	beforeCanceled := pool.Stat().CanceledAcquireCount()
	cancelCtx, stopCancel := context.WithCancel(ctx)
	entered := make(chan struct{})
	signalEntered := sync.OnceFunc(func() { close(entered) })
	var cancelWG sync.WaitGroup
	cancelWG.Go(func() {
		select {
		case <-entered:
		case <-cancelCtx.Done():
			return
		}
		timer := time.NewTimer(10 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			stopCancel()
		case <-cancelCtx.Done():
		}
	})
	defer func() {
		stopCancel()
		cancelWG.Wait()
	}()
	_, _, cancelErr := invOwn.Create(acquireNotifyContext{Context: cancelCtx, onEnter: signalEntered}, member, uuid.New().String(), "cancel@example.test")
	stopCancel()
	cancelWG.Wait()
	releaseHeld()
	if !errors.Is(cancelErr, context.Canceled) || pool.Stat().CanceledAcquireCount() <= beforeCanceled || pool.Stat().AcquiredConns() != 0 {
		t.Fatalf("canceled acquire returned %v canceled=%d acquired=%d", cancelErr, pool.Stat().CanceledAcquireCount()-beforeCanceled, pool.Stat().AcquiredConns())
	}

	s.execAdmin(t, `CREATE FUNCTION app.b1_inv_fault() RETURNS trigger LANGUAGE plpgsql AS $$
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
	s.cleanupAdmin(t, `DROP TRIGGER IF EXISTS b1_inv_sql ON app.invitations;
		DROP TRIGGER IF EXISTS b1_inv_abort ON app.invitations;
		DROP FUNCTION IF EXISTS app.b1_inv_fault()`)

	sqlKey := uuid.New().String()
	if _, _, err := invOwn.Create(ctx, member, sqlKey, "sql-fail@example.test"); !errors.Is(err, svc.ErrDependencyUnavailable) {
		t.Fatalf("SQL 55P03 returned %v, want ErrDependencyUnavailable", err)
	}
	abortKey := uuid.New().String()
	if _, _, err := invOwn.Create(ctx, member, abortKey, "commit-abort@example.test"); !errors.Is(err, postgres.ErrCommitAborted) {
		t.Fatalf("commit 40001 returned %v, want ErrCommitAborted", err)
	}
	var leakedRows int
	check(t, s.site.Admin.QueryRow(ctx, `SELECT count(*) FROM app.request_receipt WHERE idempotency_key IN ($1,$2)`, sqlKey, abortKey).Scan(&leakedRows))
	if leakedRows != 0 || pool.Stat().AcquiredConns() != 0 {
		t.Fatalf("aborted writes left rows=%d acquired=%d", leakedRows, pool.Stat().AcquiredConns())
	}
	s.execAdmin(t, `DROP TRIGGER b1_inv_abort ON app.invitations`)
	retried, out, err := invOwn.Create(ctx, member, abortKey, "commit-abort@example.test")
	if err != nil || retried.ID == "" || out != idempotency.OutcomeCreated {
		t.Fatalf("retry after confirmed abort failed: (%+v, %q, %v)", retried, out, err)
	}

	gate := s.site.Cluster.Gate(t, "invitations_app")
	gatedPool := newSingleSlot(t, gate.Config, &ownershipTracer{commitHook: gate.Hold})
	lostKey := uuid.New().String()
	done := make(chan error, 1)
	var lostWG sync.WaitGroup
	lostWG.Go(func() {
		_, _, err := (svc.Invitations{DB: gatedPool}).Create(ctx, member, lostKey, "lost-commit@example.test")
		done <- err
	})
	defer func() {
		gate.Drop()
		lostWG.Wait()
	}()
	gate.Wait(t)
	var committedID string
	check(t, s.site.Admin.QueryRow(ctx, `SELECT response->>'id' FROM app.request_receipt WHERE idempotency_key=$1`, lostKey).Scan(&committedID))
	gate.Drop()
	lostWG.Wait()
	if err := <-done; !errors.Is(err, postgres.ErrCommitUnknown) {
		t.Fatalf("lost commit returned %v, want ErrCommitUnknown", err)
	}
	waitInvPoolIdle(t, gatedPool)
	recovered, recOut, err := invOwn.Create(ctx, member, lostKey, "lost-commit@example.test")
	if err != nil || recovered.ID != committedID || recOut != idempotency.OutcomeReplayed {
		t.Fatalf("replay after lost commit got (%+v, %q, %v), want id=%s replayed", recovered, recOut, err, committedID)
	}
}

func (s *invitationsDBSuite) testRevocationBetweenLookupAndWrite(t *testing.T) {
	ctx := t.Context()
	member := s.seedMember(t)
	revoked := make(chan struct{})
	tr := &ownershipTracer{
		onLookupMiss: func() {
			_, err := s.site.Admin.Exec(ctx, `UPDATE app.team_members SET can_invite=false WHERE team_id=$1 AND account_id=$2`,
				member.TenantID, member.PrincipalID)
			if err == nil {
				close(revoked)
			}
		},
	}
	pool := newSingleSlot(t, s.site.Cluster.Config("invitations_app"), tr)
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
	check(t, s.site.Admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.invitations WHERE team_id=$1) + (SELECT count(*) FROM app.request_receipt WHERE tenant_id=$1)`, member.TenantID).Scan(&rows))
	if rows != 0 || pool.Stat().AcquiredConns() != 0 {
		t.Fatalf("revoked write left rows=%d acquired=%d", rows, pool.Stat().AcquiredConns())
	}
}

func (s *invitationsDBSuite) testAfterConnectTargetAndClosedPool(t *testing.T) {
	ctx := t.Context()
	member := s.seedMember(t)
	cfg := s.site.Cluster.Config("invitations_app")
	cfg.MaxConns = 1
	openCtx, openCancel := context.WithTimeout(ctx, 10*time.Second)
	defer openCancel()
	basePool, err := postgres.NewPool(openCtx, "invitations", cfg)
	check(t, err)
	pCfg := basePool.Config()
	basePool.Close()
	pCfg.AfterConnect = func(context.Context, *pgx.Conn) error { return postgres.ErrTarget }
	targetPool, err := pgxpool.NewWithConfig(ctx, pCfg)
	check(t, err)
	defer targetPool.Close()

	key := uuid.New().String()
	_, _, targetErr := (svc.Invitations{DB: targetPool}).Create(ctx, member, key, "target-fail@example.test")
	if !errors.Is(targetErr, svc.ErrDependencyUnavailable) {
		t.Fatalf("AfterConnect ErrTarget returned %v, want ErrDependencyUnavailable", targetErr)
	}
	requireInvitationOutcomes(t, s.logs.String(), member.InvitationScope(svc.CreateInvitation, key).Ref(), "unavailable")

	closedPool := newSingleSlot(t, s.site.Cluster.Config("invitations_app"), nil)
	closedPool.Close()
	_, _, closedErr := (svc.Invitations{DB: closedPool}).Create(ctx, member, key, "closed-pool@example.test")
	if !errors.Is(closedErr, svc.ErrDependencyUnavailable) {
		t.Fatalf("closed pool Create returned %v, want ErrDependencyUnavailable", closedErr)
	}
	requireInvitationOutcomes(t, s.logs.String(), member.InvitationScope(svc.CreateInvitation, key).Ref(), "unavailable", "unavailable")
}

func (s *invitationsDBSuite) testAcquireDiagnosticPanicReleasesSlot(t *testing.T) {
	ctx := t.Context()
	cfg := s.site.Cluster.Config("invitations_app")
	cfg.MaxConns = 1
	pool := openPool(t, "invitations", cfg)
	observer := postgres.Observer{Pool: pool, Message: "invitations postgres"}
	var caught any
	func() {
		prev := slog.Default()
		defer slog.SetDefault(prev)
		slog.SetDefault(local.NewLogger(panickingLogWriter{}))
		defer func() { caught = recover() }()
		conn, err := observer.Acquire(ctx, time.Second, 0)
		check(t, err)
		conn.Release()
	}()
	if got := pool.Stat().AcquiredConns(); got != 0 {
		t.Fatalf("acquire diagnostic panic leaked %d connections", got)
	}
	if caught != "synthetic_log_panic" {
		t.Fatalf("unexpected panic from acquire diagnostic: %v", caught)
	}
	check(t, pool.Ping(ctx))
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
	shouldPanic := tr.panicOnLookup && q.CommandTag.RowsAffected() == 1
	if shouldPanic {
		tr.panicOnLookup = false
	}
	var fn func()
	if !shouldPanic && q.CommandTag.RowsAffected() == 0 && tr.onLookupMiss != nil && !tr.missFired {
		tr.missFired = true
		fn = tr.onLookupMiss
		tr.onLookupMiss = nil
	}
	tr.mu.Unlock()
	if shouldPanic {
		panic("synthetic_tracer_lookup_panic")
	}
	if fn != nil {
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
