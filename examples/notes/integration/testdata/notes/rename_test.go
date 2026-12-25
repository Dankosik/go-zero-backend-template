//go:build integration

package notes

import (
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx"

	"example.com/backend/internal/platform/postgres"
)

type phaseLog struct {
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
	l.events = append(l.events, event.Phase+"="+event.Outcome)
	if event.Phase == l.cancelAfter && event.Outcome == "ok" {
		l.cancel()
	}
	return len(p), nil
}

type renameTrace struct {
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

func (*renameTrace) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	return ctx
}

func (r *renameTrace) TraceAcquireEnd(ctx context.Context, _ *pgxpool.Pool, data pgxpool.TraceAcquireEndData) {
	if r.holdAcquire && data.Err == nil {
		r.holdAcquire = false
		<-ctx.Done()
	}
}

func (r *renameTrace) TraceQueryStart(ctx context.Context, c *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	verb := strings.ToUpper(strings.Fields(data.SQL)[0])
	if verb == "SELECT" && c.PgConn().TxStatus() == 'I' {
		return ctx
	}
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
	}
	if verb == "ROLLBACK" {
		if r.cancelOnRollback != nil {
			r.cancelOnRollback()
		}
		end, ok := ctx.Deadline()
		left := time.Until(end)
		r.bounded = ok && ctx.Err() == nil && left > 0 && left <= 100*time.Millisecond
		if r.disconnect {
			_ = c.Close(ctx)
		}
	}
	return ctx
}

func (r *renameTrace) TraceQueryEnd(ctx context.Context, c *pgx.Conn, data pgx.TraceQueryEndData) {
	if p, ok := errors.AsType[*pgconn.PgError](data.Err); ok {
		r.state = p.Code
	}
	if data.Err == nil && data.CommandTag.String() == "ROLLBACK" {
		r.rolledBack = c.PgConn().TxStatus() == 'I'
	}
	if data.Err == nil && data.CommandTag.Update() && data.CommandTag.RowsAffected() == 1 && r.afterUpdate != nil {
		r.afterUpdate(ctx, c)
	}
}

func TestRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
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
	defer observer.Close(ctx)
	var trace renameTrace
	cfg.ConnConfig.Tracer = &trace
	cfg.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal("application pool failed")
	}
	defer pool.Close()
	notes := Notes{DB: pool, SpaceID: 1}
	if pool.Ping(ctx) != nil {
		t.Fatal("application login failed")
	}
	trace.holdAcquire = true
	conn, err := postgres.Acquire(ctx, pool, 50*time.Millisecond)
	if conn != nil || !errors.Is(err, postgres.ErrAcquireTimeout) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil ||
		trace.holdAcquire || pool.Stat().AcquiredConns() != 0 {
		t.Fatal("late acquisition did not return the slot and report only the wait timeout")
	}
	t.Run("cancel_after_acquire", func(t *testing.T) {
		call, stop := context.WithCancel(ctx)
		defer stop()
		logs := phaseLog{cancelAfter: "acquire", cancel: stop}
		defer logx.SetWriter(logx.Reset())
		logx.SetWriter(logx.NewWriter(&logs))
		note, err := notes.Get(call, 1)
		if !errors.Is(err, context.Canceled) || note != (Note{}) || pool.Stat().AcquiredConns() != 0 ||
			!slices.Contains(logs.events, "before_get=canceled") {
			t.Fatalf("interrupted read returned outcome=%T, events=%v", err, logs.events)
		}
	})
	trace = renameTrace{}
	short, stop := context.WithTimeout(ctx, 400*time.Millisecond)
	before := pool.Stat().AcquireCount()
	empty, failure := notes.Rename(short, Edit{Actor: 7, ID: 60, Expected: 1, Op: [16]byte{61}, Title: "short"})
	stop()
	if !errors.Is(failure, context.DeadlineExceeded) || empty != (EditResult{}) || pool.Stat().AcquireCount() != before || len(trace.commands) != 0 {
		t.Fatal("started work without the commit reserve")
	}
	if _, err := observer.Exec(ctx, "INSERT INTO app.note(space_id,id,title) VALUES(1,60,'one'),(2,60,'two')"); err != nil {
		t.Fatal("could not seed scope controls")
	}
	t.Run("cancel_after_write", func(t *testing.T) {
		call, stop := context.WithCancel(ctx)
		defer stop()
		logs := phaseLog{cancelAfter: "write", cancel: stop}
		defer logx.SetWriter(logx.Reset())
		logx.SetWriter(logx.NewWriter(&logs))
		got, err := notes.Rename(call, Edit{ID: 60, Actor: 7, Expected: 1, Op: [16]byte{62}, Title: "pending"})
		if !errors.Is(err, context.Canceled) || got != (EditResult{}) || !trace.rolledBack ||
			!slices.Contains(logs.events, "before_commit=canceled") {
			t.Fatalf("interrupted write returned outcome=%T, events=%v", err, logs.events)
		}
	})
	for _, scope := range []struct {
		space, actor, expected int64
		title                  string
	}{{1, 7, 1, "first"}, {2, 7, 1, "other space"}, {1, 8, 2, "other actor"}} {
		scoped := Notes{DB: pool, SpaceID: scope.space}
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
	if _, err := observer.Exec(ctx, `INSERT INTO app.note(space_id,id,title) SELECT 1,id,'before' FROM generate_series(40,49) id;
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
    WHEN (NEW.id BETWEEN 40 AND 49 AND NEW.title='55P03') EXECUTE FUNCTION app.reject_rename();
 CREATE CONSTRAINT TRIGGER reject_commit AFTER UPDATE ON app.note DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    WHEN (NEW.id BETWEEN 40 AND 49 AND NEW.title IN ('23514','40001','40P01','40003','08007')) EXECUTE FUNCTION app.reject_rename();`); err != nil {
		t.Fatal("could not prepare rollback cases")
	}
	defer func() {
		if _, err := observer.Exec(ctx, `DROP TRIGGER reject_update ON app.note; DROP TRIGGER reject_commit ON app.note; DROP FUNCTION app.reject_rename();
 DROP TRIGGER check_settings ON app.edit; DROP FUNCTION app.require_edit_settings()`); err != nil {
			t.Error("could not remove rollback fixtures")
		}
	}()

	for i, tc := range []struct {
		name, state, end string
		want             error
	}{
		{"panic", "", "ROLLBACK", nil},
		{"cancel", "", "ROLLBACK", context.Canceled},
		{"stale", "", "ROLLBACK", ErrConflict},
		{"update", pgerrcode.LockNotAvailable, "ROLLBACK", ErrUnavailable},
		{"constraint", pgerrcode.CheckViolation, "COMMIT", ErrAborted},
		{"serialization", pgerrcode.SerializationFailure, "COMMIT", ErrUnavailable},
		{"deadlock", pgerrcode.DeadlockDetected, "COMMIT", ErrUnavailable},
		{"unknown_statement", pgerrcode.StatementCompletionUnknown, "COMMIT", ErrOutcomeUnknown},
		{"unknown_transaction", pgerrcode.TransactionResolutionUnknown, "COMMIT", ErrOutcomeUnknown},
		{"aborted", pgerrcode.DivisionByZero, "SELECT COMMIT", ErrAborted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := int64(40 + i)
			edit := Edit{ID: id, Actor: 7, Expected: 1, Op: [16]byte{byte(id)}, Title: tc.name}
			call, stop := context.WithCancel(ctx)
			defer stop()
			trace = renameTrace{}
			var wantPanic any
			switch tc.name {
			case "panic":
				wantPanic = errors.New("stop after update")
				trace.afterUpdate = func(context.Context, *pgx.Conn) { panic(wantPanic) }
			case "cancel":
				trace.afterUpdate = func(context.Context, *pgx.Conn) { stop() }
			case "stale":
				edit.Expected = 2
				trace.cancelOnRollback = stop
			case "aborted":
				trace.afterUpdate = func(ctx context.Context, c *pgx.Conn) { _, _ = c.Exec(ctx, "SELECT 1 / 0") }
			default:
				edit.Title = tc.state
			}
			var got EditResult
			var failure error
			var caught any
			func() {
				defer func() { caught = recover() }()
				got, failure = notes.Rename(call, edit)
			}()
			if tc.name == "stale" && (!errors.Is(call.Err(), context.Canceled) || !errors.Is(failure, ErrConflict)) {
				t.Fatal("cancellation during rollback replaced an established revision conflict")
			}
			if caught != wantPanic || got != (EditResult{}) || !errors.Is(failure, tc.want) {
				t.Fatalf("unexpected outcome %T, panic=%t, provisional result=%t", failure, caught != nil, got != (EditResult{}))
			}
			if strings.Join(trace.commands, " ") != "BEGIN SET INSERT UPDATE "+tc.end || trace.state != tc.state {
				t.Fatal("unexpected transaction sequence or server error")
			}
			if tc.end == "ROLLBACK" && !trace.bounded || tc.end != "COMMIT" && !trace.rolledBack {
				t.Fatal("missing bounded cleanup or rollback confirmation")
			}
			pid := trace.pid
			var ok bool
			if err := observer.QueryRow(ctx, `SELECT title='before' AND revision=1 AND NOT EXISTS(SELECT FROM app.edit WHERE space_id=1 AND note_id=$1)
    FROM app.note WHERE space_id=1 AND id=$1`, id).Scan(&ok); err != nil || !ok {
				t.Fatal("failed attempt changed durable data")
			}
			edit.Expected, edit.Title = 1, "after"
			trace = renameTrace{}
			bounded, finish := context.WithTimeout(ctx, 1200*time.Millisecond)
			deadline, _ := bounded.Deadline()
			got, failure = notes.Rename(bounded, edit)
			finish()
			if failure != nil || got != (EditResult{Revision: 2, Changed: true}) || trace.pid != pid ||
				strings.Join(trace.commands, " ") != "BEGIN SET INSERT UPDATE COMMIT" {
				t.Fatal("expected one successful write on the same connection")
			}
			if trace.commitEnd.Sub(trace.updateEnd) != 550*time.Millisecond || deadline.Sub(trace.commitEnd) != 50*time.Millisecond {
				t.Fatal("lost the commit or response reserve")
			}
			if tc.name == "cancel" {
				trace = renameTrace{disconnect: true}
				got, failure = notes.Rename(ctx, edit)
				if failure != nil || got != (EditResult{Revision: 2}) || !trace.bounded || trace.rolledBack ||
					strings.Join(trace.commands, " ") != "BEGIN SET INSERT SELECT ROLLBACK" || pool.Ping(ctx) != nil {
					t.Fatal("cleanup failure changed the replay outcome or exhausted the pool")
				}
				trace = renameTrace{}
				got, failure = notes.Rename(ctx, edit)
				if failure != nil || got != (EditResult{Revision: 2}) || trace.pid == pid || !trace.rolledBack ||
					strings.Join(trace.commands, " ") != "BEGIN SET INSERT SELECT ROLLBACK" {
					t.Fatal("expected a replay on a replacement connection")
				}
			}
			if err := observer.QueryRow(ctx, `SELECT title='after' AND revision=2 AND (SELECT count(*)=1 FROM app.edit WHERE space_id=1 AND note_id=$1)
    FROM app.note WHERE space_id=1 AND id=$1`, id).Scan(&ok); err != nil || !ok {
				t.Fatal("expected exactly one durable change")
			}
			if err := pool.QueryRow(ctx, `SELECT current_setting('transaction_isolation')='repeatable read'
 AND current_setting('lock_timeout')='75ms' AND current_setting('statement_timeout')='250ms'`).Scan(&ok); err != nil || !ok {
				t.Fatal("write settings escaped the transaction")
			}
		})
	}
}
