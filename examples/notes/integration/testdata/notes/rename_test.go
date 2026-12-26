//go:build integration

package notes

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
)

func cleanupContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
}

type phaseLog struct {
	mu          sync.Mutex
	cancelAfter string
	cancel      context.CancelFunc
	events      []string
}

func (l *phaseLog) Write(p []byte) (int, error) {
	var event struct {
		Phase   string `json:"phase"`
		Outcome string `json:"outcome"`
	}
	if err := json.Unmarshal(p, &event); err != nil {
		return 0, err
	}
	var cancel context.CancelFunc
	l.mu.Lock()
	l.events = append(l.events, event.Phase+"="+event.Outcome)
	if event.Phase == l.cancelAfter && event.Outcome == "ok" {
		cancel = l.cancel
	}
	l.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return len(p), nil
}

func (l *phaseLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

type renameTraceConfig struct {
	afterUpdate      func(context.Context, *pgx.Conn)
	cancelOnRollback context.CancelFunc
	holdAcquire      bool
	disconnect       bool
}

type renameTraceSnapshot struct {
	pid         uint32
	commands    []string
	state       string
	holdAcquire bool
	bounded     bool
	rolledBack  bool
	updateEnd   time.Time
	commitEnd   time.Time
}

type renameTrace struct {
	mu               sync.Mutex
	pid              uint32
	commands         []string
	state            string
	afterUpdate      func(context.Context, *pgx.Conn)
	cancelOnRollback context.CancelFunc
	holdAcquire      bool
	disconnect       bool
	bounded          bool
	rolledBack       bool
	updateEnd        time.Time
	commitEnd        time.Time
}

func (r *renameTrace) reset(cfg renameTraceConfig) {
	r.mu.Lock()
	r.pid = 0
	r.commands = nil
	r.state = ""
	r.afterUpdate = cfg.afterUpdate
	r.cancelOnRollback = cfg.cancelOnRollback
	r.holdAcquire = cfg.holdAcquire
	r.disconnect = cfg.disconnect
	r.bounded = false
	r.rolledBack = false
	r.updateEnd = time.Time{}
	r.commitEnd = time.Time{}
	r.mu.Unlock()
}

func (r *renameTrace) snapshot() renameTraceSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	return renameTraceSnapshot{
		pid:         r.pid,
		commands:    slices.Clone(r.commands),
		state:       r.state,
		holdAcquire: r.holdAcquire,
		bounded:     r.bounded,
		rolledBack:  r.rolledBack,
		updateEnd:   r.updateEnd,
		commitEnd:   r.commitEnd,
	}
}

func (*renameTrace) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	return ctx
}

func (r *renameTrace) TraceAcquireEnd(ctx context.Context, _ *pgxpool.Pool, data pgxpool.TraceAcquireEndData) {
	r.mu.Lock()
	hold := r.holdAcquire && data.Err == nil
	if hold {
		r.holdAcquire = false
	}
	r.mu.Unlock()
	if hold {
		<-ctx.Done()
	}
}

func (r *renameTrace) TraceQueryStart(ctx context.Context, c *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	fields := strings.Fields(data.SQL)
	if len(fields) == 0 {
		return ctx
	}
	verb := strings.ToUpper(fields[0])
	if verb == "SELECT" && c.PgConn().TxStatus() == 'I' {
		return ctx
	}
	var cancelOnRollback context.CancelFunc
	var disconnect bool
	r.mu.Lock()
	if r.pid == 0 {
		r.pid = c.PgConn().PID()
	}
	if r.pid != c.PgConn().PID() {
		r.commands = append(r.commands, "changed connection")
	}
	r.commands = append(r.commands, verb)
	switch verb {
	case "UPDATE":
		r.updateEnd, _ = ctx.Deadline()
	case "COMMIT":
		r.commitEnd, _ = ctx.Deadline()
	case "ROLLBACK":
		cancelOnRollback = r.cancelOnRollback
		disconnect = r.disconnect
	}
	r.mu.Unlock()
	if verb == "ROLLBACK" {
		if cancelOnRollback != nil {
			cancelOnRollback()
		}
		end, ok := ctx.Deadline()
		left := time.Until(end)
		bounded := ok && ctx.Err() == nil && left > 0 && left <= 100*time.Millisecond
		r.mu.Lock()
		r.bounded = bounded
		r.mu.Unlock()
		if disconnect {
			_ = c.Close(ctx)
		}
	}
	return ctx
}

func (r *renameTrace) TraceQueryEnd(ctx context.Context, c *pgx.Conn, data pgx.TraceQueryEndData) {
	var afterUpdate func(context.Context, *pgx.Conn)
	r.mu.Lock()
	if p, ok := errors.AsType[*pgconn.PgError](data.Err); ok {
		r.state = p.Code
	}
	if data.Err == nil && data.CommandTag.String() == "ROLLBACK" {
		r.rolledBack = c.PgConn().TxStatus() == 'I'
	}
	if data.Err == nil && data.CommandTag.Update() && data.CommandTag.RowsAffected() == 1 {
		afterUpdate = r.afterUpdate
	}
	r.mu.Unlock()
	if afterUpdate != nil {
		afterUpdate(ctx, c)
	}
}

type rollbackEnv struct {
	observer *pgx.Conn
	pool     *pgxpool.Pool
	trace    *renameTrace
	notes    Notes
}

func setupRollbackEnv(t *testing.T, ctx context.Context) *rollbackEnv {
	t.Helper()
	base, err := postgres.NewPool(ctx, "notes", postgres.Config{
		Address: "127.0.0.1:5432", Database: "notes", User: "notes_app", MaxConns: 1,
		PasswordFile: "/run/probe/notes_app", CAFile: "/run/probe/ca.crt",
	})
	if err != nil {
		t.Fatal("application configuration failed")
	}
	cfg := base.Config()
	base.Close()
	operator := cfg.ConnConfig.Copy()
	password, err := os.ReadFile("/run/probe/postgres")
	if err != nil {
		t.Fatal("operator credentials unavailable")
	}
	operator.User, operator.Password = "postgres", string(password)
	observer, err := pgx.ConnectConfig(ctx, operator)
	if err != nil {
		t.Fatal("observer connection failed")
	}
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = observer.Close(cleanCtx)
	})
	trace := &renameTrace{}
	cfg.ConnConfig.Tracer = trace
	cfg.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal("application pool failed")
	}
	t.Cleanup(pool.Close)
	if pool.Ping(ctx) != nil {
		t.Fatal("application login failed")
	}
	return &rollbackEnv{
		observer: observer,
		pool:     pool,
		trace:    trace,
		notes:    Notes{DB: pool, SpaceID: 1},
	}
}

func (e *rollbackEnv) verifyAcquireTimeoutAndCommitReserve(t *testing.T, ctx context.Context) {
	t.Helper()
	e.trace.reset(renameTraceConfig{holdAcquire: true})
	conn, err := (postgres.Observer{Pool: e.pool}).Acquire(ctx, 50*time.Millisecond, 0)
	if conn != nil || !errors.Is(err, postgres.ErrAcquireTimeout) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil ||
		e.trace.snapshot().holdAcquire || e.pool.Stat().AcquiredConns() != 0 {
		t.Fatal("late acquisition did not return the slot and report only the wait timeout")
	}
	t.Run("cancel_after_acquire", func(t *testing.T) {
		call, stop := context.WithCancel(ctx)
		defer stop()
		logs := phaseLog{cancelAfter: "acquire", cancel: stop}
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
		defer slog.SetDefault(prev)
		note, err := e.notes.Get(call, 1)
		events := logs.snapshot()
		if !errors.Is(err, context.Canceled) || note != (Note{}) || e.pool.Stat().AcquiredConns() != 0 ||
			!slices.Contains(events, "before_get=canceled") {
			t.Fatalf("interrupted read returned outcome=%T, events=%v", err, events)
		}
	})
	e.trace.reset(renameTraceConfig{})
	short, stop := context.WithTimeout(ctx, 400*time.Millisecond)
	before := e.pool.Stat().AcquireCount()
	empty, failure := e.notes.Rename(short, Edit{Actor: 7, ID: 60, Expected: 1, Op: [16]byte{61}, Title: "short"})
	stop()
	if !errors.Is(failure, context.DeadlineExceeded) || empty != (EditResult{}) || e.pool.Stat().AcquireCount() != before || len(e.trace.snapshot().commands) != 0 {
		t.Fatal("started work without the commit reserve")
	}
}

func (e *rollbackEnv) verifyScopedReceipts(t *testing.T, ctx context.Context) {
	t.Helper()
	if _, err := e.observer.Exec(ctx, "INSERT INTO app.note(space_id,id,title) VALUES(1,60,'one'),(2,60,'two')"); err != nil {
		t.Fatal("could not seed scope controls")
	}
	t.Run("cancel_after_write", func(t *testing.T) {
		e.trace.reset(renameTraceConfig{})
		call, stop := context.WithCancel(ctx)
		defer stop()
		logs := phaseLog{cancelAfter: "write", cancel: stop}
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
		defer slog.SetDefault(prev)
		got, err := e.notes.Rename(call, Edit{ID: 60, Actor: 7, Expected: 1, Op: [16]byte{62}, Title: "pending"})
		events := logs.snapshot()
		if !errors.Is(err, context.Canceled) || got != (EditResult{}) || !e.trace.snapshot().rolledBack ||
			!slices.Contains(events, "before_commit=canceled") {
			t.Fatalf("interrupted write returned outcome=%T, events=%v", err, events)
		}
	})
	for _, scope := range []struct {
		space, actor, expected int64
		title                  string
	}{{1, 7, 1, "first"}, {2, 7, 1, "other space"}, {1, 8, 2, "other actor"}} {
		scoped := Notes{DB: e.pool, SpaceID: scope.space}
		input := Edit{ID: 60, Actor: scope.actor, Expected: scope.expected, Op: [16]byte{60}, Title: scope.title}
		got, err := scoped.Rename(ctx, input)
		if err != nil || !got.Changed || got.Revision != scope.expected+1 {
			t.Fatalf("independent operation failed, outcome=%T changed=%t", err, got.Changed)
		}
		repeated, err := scoped.Rename(ctx, input)
		if err != nil || repeated.Changed || repeated.Revision != got.Revision {
			t.Fatal("replay chose a receipt from another scope")
		}
	}
}

func (e *rollbackEnv) installTriggers(t *testing.T, ctx context.Context) {
	t.Helper()
	if _, err := e.observer.Exec(ctx, `INSERT INTO app.note(space_id,id,title) SELECT 1,id,'before' FROM generate_series(40,49) id;
 CREATE FUNCTION app.require_edit_settings() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
    IF current_setting('transaction_isolation') <> 'read committed'
       OR current_setting('lock_timeout') <> '650ms'
       OR current_setting('statement_timeout') <> '750ms' THEN
        RAISE EXCEPTION 'missing transaction settings';
    END IF;
    RETURN NEW;
 END;
 $$;
 CREATE TRIGGER check_settings BEFORE INSERT ON app.edit FOR EACH ROW EXECUTE FUNCTION app.require_edit_settings();
 CREATE FUNCTION app.reject_rename() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
    RAISE EXCEPTION USING ERRCODE=NEW.title, MESSAGE='rejected edit', SCHEMA='app', TABLE='note', CONSTRAINT='note_confirmed';
 END;
 $$;
 CREATE TRIGGER reject_update BEFORE UPDATE ON app.note FOR EACH ROW
    WHEN (NEW.id BETWEEN 40 AND 49 AND NEW.title IN ('55P03','57014')) EXECUTE FUNCTION app.reject_rename();`); err != nil {
		t.Fatal("could not prepare rollback cases")
	}
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		if _, err := e.observer.Exec(cleanCtx, `DROP TRIGGER IF EXISTS reject_update ON app.note; DROP FUNCTION IF EXISTS app.reject_rename();
 DROP TRIGGER IF EXISTS check_settings ON app.edit; DROP FUNCTION IF EXISTS app.require_edit_settings()`); err != nil {
			t.Error("could not remove rollback fixtures")
		}
	})
}

type rollbackCase struct {
	name, state, end string
	want             error
}

func (e *rollbackEnv) runRollbackCase(t *testing.T, ctx context.Context, index int, tc rollbackCase) {
	t.Helper()
	id := int64(40 + index)
	edit := Edit{ID: id, Actor: 7, Expected: 1, Op: [16]byte{byte(id)}, Title: tc.name}
	call, stop := context.WithCancel(ctx)
	defer stop()
	var cfg renameTraceConfig
	var wantPanic any
	switch tc.name {
	case "panic":
		wantPanic = errors.New("stop after update")
		cfg.afterUpdate = func(context.Context, *pgx.Conn) { panic(wantPanic) }
	case "cancel":
		cfg.afterUpdate = func(context.Context, *pgx.Conn) { stop() }
	case "stale":
		edit.Expected = 2
		cfg.cancelOnRollback = stop
	case "aborted":
		cfg.afterUpdate = func(ctx context.Context, c *pgx.Conn) { _, _ = c.Exec(ctx, "SELECT 1 / 0") }
	default:
		edit.Title = tc.state
	}
	e.trace.reset(cfg)
	var got EditResult
	var failure error
	var caught any
	func() {
		defer func() { caught = recover() }()
		got, failure = e.notes.Rename(call, edit)
	}()
	if tc.name == "stale" && (!errors.Is(call.Err(), context.Canceled) || !errors.Is(failure, ErrVersionConflict)) {
		t.Fatal("cancellation during rollback replaced an established revision conflict")
	}
	if caught != wantPanic || got != (EditResult{}) || !errors.Is(failure, tc.want) {
		t.Fatalf("unexpected outcome %T, panic=%t, provisional result=%t", failure, caught != nil, got != (EditResult{}))
	}
	if tc.name == "timeout" {
		if kind, cause := postgres.Classify(ctx, failure); kind != postgres.Timeout || cause != pgerrcode.QueryCanceled {
			t.Fatalf("statement timeout lost PostgreSQL cause, got %v/%s", kind, cause)
		}
	}
	snap := e.trace.snapshot()
	if strings.Join(snap.commands, " ") != "BEGIN INSERT UPDATE "+tc.end || snap.state != tc.state {
		t.Fatalf("unexpected transaction sequence %v or SQLSTATE %q", snap.commands, snap.state)
	}
	if tc.end == "ROLLBACK" && !snap.bounded || !snap.rolledBack {
		t.Fatal("missing bounded cleanup or rollback confirmation")
	}
	pid := snap.pid
	var ok bool
	if err := e.observer.QueryRow(ctx, `SELECT title='before' AND revision=1 AND NOT EXISTS(SELECT FROM app.edit WHERE space_id=1 AND note_id=$1)
    FROM app.note WHERE space_id=1 AND id=$1`, id).Scan(&ok); err != nil || !ok {
		t.Fatal("failed attempt changed durable data")
	}
	edit.Expected, edit.Title = 1, "after"
	e.trace.reset(renameTraceConfig{})
	bounded, finish := context.WithTimeout(ctx, 1200*time.Millisecond)
	deadline, _ := bounded.Deadline()
	got, failure = e.notes.Rename(bounded, edit)
	finish()
	snap = e.trace.snapshot()
	if failure != nil || got != (EditResult{Revision: 2, Changed: true}) || snap.pid != pid ||
		strings.Join(snap.commands, " ") != "BEGIN INSERT UPDATE COMMIT" {
		t.Fatal("expected one successful write on the same connection")
	}
	if snap.commitEnd.Sub(snap.updateEnd) != 550*time.Millisecond || deadline.Sub(snap.commitEnd) != 50*time.Millisecond {
		t.Fatal("lost the commit or response reserve")
	}
	if tc.name == "cancel" {
		e.trace.reset(renameTraceConfig{disconnect: true})
		got, failure = e.notes.Rename(ctx, edit)
		snap = e.trace.snapshot()
		if failure != nil || got != (EditResult{Revision: 2}) || !snap.bounded || snap.rolledBack ||
			strings.Join(snap.commands, " ") != "BEGIN INSERT SELECT ROLLBACK" || e.pool.Ping(ctx) != nil {
			t.Fatal("cleanup failure changed the replay outcome or exhausted the pool")
		}
		e.trace.reset(renameTraceConfig{})
		got, failure = e.notes.Rename(ctx, edit)
		snap = e.trace.snapshot()
		if failure != nil || got != (EditResult{Revision: 2}) || snap.pid == pid || !snap.rolledBack ||
			strings.Join(snap.commands, " ") != "BEGIN INSERT SELECT ROLLBACK" {
			t.Fatal("expected a replay on a replacement connection")
		}
	}
	if err := e.observer.QueryRow(ctx, `SELECT title='after' AND revision=2 AND (SELECT count(*)=1 FROM app.edit WHERE space_id=1 AND note_id=$1)
    FROM app.note WHERE space_id=1 AND id=$1`, id).Scan(&ok); err != nil || !ok {
		t.Fatal("expected exactly one durable change")
	}
	if err := e.pool.QueryRow(ctx, `SELECT current_setting('transaction_isolation')='repeatable read'
 AND current_setting('lock_timeout')='75ms' AND current_setting('statement_timeout')='250ms'`).Scan(&ok); err != nil || !ok {
		t.Fatal("write settings escaped the transaction")
	}
}

func TestRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	env := setupRollbackEnv(t, ctx)
	env.verifyAcquireTimeoutAndCommitReserve(t, ctx)
	env.verifyScopedReceipts(t, ctx)
	env.installTriggers(t, ctx)

	for i, tc := range []rollbackCase{
		{"panic", "", "ROLLBACK", nil},
		{"cancel", "", "ROLLBACK", context.Canceled},
		{"stale", "", "ROLLBACK", ErrVersionConflict},
		{"update", pgerrcode.LockNotAvailable, "ROLLBACK", ErrUnavailable},
		{"timeout", pgerrcode.QueryCanceled, "ROLLBACK", ErrTimeout},
		{"aborted", pgerrcode.DivisionByZero, "SELECT COMMIT", ErrAborted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env.runRollbackCase(t, ctx, i, tc)
		})
	}
}
