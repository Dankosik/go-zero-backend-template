//go:build messaging

package consumer_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"example.com/backend/internal/platform/inbox"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/adoption/testdata/messaging/services/audit/internal/consumer"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestAuditCanceledBeforeCommit(t *testing.T) {
	_, pool, admin := database(t)
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	d := delivery(t, 1)
	var pid uint32
	err := inbox.Transact(call, pool, func(tx pgx.Tx) error {
		pid = tx.Conn().PgConn().PID()
		if err := consumer.Apply(call, tx, d); err != nil {
			return err
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) || !errors.Is(err, postgres.ErrCommitAborted) || pool.Stat().AcquiredConns() != 0 {
		t.Fatalf("unexpected cancellation outcome %v", err)
	}
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox) AND NOT EXISTS(SELECT FROM app.audit_entry)`)
	var next uint32
	check(t, pool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&next))
	if pid != next {
		t.Fatal("cancellation lost the active session")
	}
	check(t, inbox.Process(ctx, pool, d, consumer.Apply))
	expectSQL(t, admin, `SELECT (SELECT count(*)=1 FROM app.inbox) AND (SELECT count(*)=1 FROM app.audit_entry)`)
}

func TestAuditCommitRejection(t *testing.T) {
	_, pool, admin := database(t)
	ctx := t.Context()
	_, err := admin.Exec(ctx, `CREATE FUNCTION app.reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION USING ERRCODE=current_setting('test.sqlstate');
		END $$;
		CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT ON app.audit_entry
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
		WHEN (current_setting('test.sqlstate', true) <> '') EXECUTE FUNCTION app.reject_commit()`)
	check(t, err)
	d := delivery(t, 1)
	for _, code := range []string{"40001", "40P01", "40003", "08007"} {
		t.Run(code, func(t *testing.T) {
			calls := 0
			err := inbox.Process(ctx, pool, d, func(ctx context.Context, tx pgx.Tx, d inbox.Delivery) error {
				calls++
				if _, err := tx.Exec(ctx, "SELECT set_config('test.sqlstate', $1, true)", code); err != nil {
					return err
				}
				return consumer.Apply(ctx, tx, d)
			})
			unknown := code == "40003" || code == "08007"
			pg, ok := errors.AsType[*pgconn.PgError](err)
			if calls != 1 || errors.Is(err, inbox.ErrUncertain) != unknown || errors.Is(err, postgres.ErrCommitAborted) == unknown ||
				!ok || pg.Code != code {
				t.Fatalf("called %d times, commit error %v", calls, err)
			}
			expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox) AND NOT EXISTS(SELECT FROM app.audit_entry)`)
		})
	}
	check(t, inbox.Process(ctx, pool, d, consumer.Apply))
	expectSQL(t, admin, `SELECT (SELECT count(*)=1 FROM app.inbox) AND (SELECT count(*)=1 FROM app.audit_entry)`)
}
