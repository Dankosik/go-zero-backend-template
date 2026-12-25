//go:build integration

package messaging_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	orders "example.com/backend/examples/messaging/orders/integration"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

const (
	shop     = "../../../examples/messaging"
	oldEvent = "019b9523-d718-7871-9e50-8abedb47bcb7"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func inspect(t *testing.T, c *pgtest.Cluster, owner string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), c.AdminDSN(owner))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = conn.Close(cleanCtx)
	})
	return conn
}

func assert(t *testing.T, db *pgx.Conn, sql string, args ...any) {
	t.Helper()
	var ok bool
	check(t, db.QueryRow(t.Context(), sql, args...).Scan(&ok))
	if !ok {
		t.Fatalf("unexpected state: %s", sql)
	}
}

func await(t *testing.T, db *pgx.Conn, sql string, args ...any) {
	t.Helper()
	pgtest.AwaitSQL(t, db, 20*time.Second, 25*time.Millisecond, sql, args...)
}

type review struct {
	EventID string `json:"event_id"`
}

func (review) Kind() string { return "fixture_draft_review_v1" }

type reviewV2 review

func (reviewV2) Kind() string          { return "fixture_draft_review_v2" }
func (reviewV2) KindAliases() []string { return []string{"fixture_draft_review_v1"} }

type workerRun struct {
	done chan struct{}
	err  error
	stop func()
}

func (w *workerRun) await(t *testing.T, db *pgx.Conn, sql string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	pending := errors.New("condition is still false")
	_, err := backoff.Retry(ctx, func() (bool, error) {
		select {
		case <-w.done:
			if w.err != nil {
				return false, backoff.Permanent(fmt.Errorf("candidate worker exited early: %w", w.err))
			}
			return false, backoff.Permanent(errors.New("candidate worker exited early"))
		default:
		}
		var ok bool
		if err := db.QueryRow(ctx, sql, args...).Scan(&ok); err != nil {
			return false, backoff.Permanent(err)
		}
		if !ok {
			return false, pending
		}
		return true, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("waiting for %s: %v", sql, err)
	}
}

func elect(t *testing.T, db *pgx.Conn, pool *pgxpool.Pool, r *jobs.Registry) (string, *workerRun) {
	t.Helper()
	await(t, db, "SELECT NOT EXISTS(SELECT FROM app.river_leader)")
	var startedAt time.Time
	check(t, db.QueryRow(t.Context(), "SELECT clock_timestamp()").Scan(&startedAt))
	ctx, cancel := context.WithCancel(t.Context())
	w := &workerRun{done: make(chan struct{})}
	go func() {
		w.err = jobs.Run(ctx, pool, r)
		close(w.done)
	}()
	w.stop = sync.OnceFunc(func() {
		cancel()
		<-w.done
		if w.err != nil {
			t.Errorf("candidate worker stopped: %v", w.err)
		}
	})
	t.Cleanup(w.stop)
	w.await(t, db, "SELECT EXISTS(SELECT FROM app.river_leader WHERE expires_at>now()) AND EXISTS(SELECT FROM app.river_queue WHERE updated_at>=$1)", startedAt)
	var id string
	check(t, db.QueryRow(t.Context(), "SELECT leader_id FROM app.river_leader").Scan(&id))
	return id, w
}

func TestRetainedRiverHistory(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, shop+"/orders", "orders", "app,worker")
	db := inspect(t, c, "orders")
	startup, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	app, err := postgres.NewPool(startup, "orders", c.Config("orders_app"))
	check(t, err)
	t.Cleanup(app.Close)
	pool, err := postgres.NewWorkerPool(startup, "orders", c.Config("orders_worker"))
	check(t, err)
	t.Cleanup(pool.Close)
	client, err := enqueue.NewInserter()
	check(t, err)

	for _, state := range []string{"available", "pending", "scheduled", "running", "retryable", "completed", "cancelled", "discarded"} {
		t.Run(state, func(t *testing.T) {
			ctx := t.Context()
			_, err := db.Exec(ctx, "TRUNCATE app.river_job")
			check(t, err)
			var id int64
			var attempt int
			check(t, db.QueryRow(ctx, `INSERT INTO app.river_job
				(kind, queue, args, state, created_at, scheduled_at, attempt, attempted_at, max_attempts, finalized_at)
				VALUES ('fixture_draft_review_v1', 'reviews', jsonb_build_object('event_id',$2::text), $1::app.river_job_state,
					now()-interval '31 days', now()-interval '30 days',
					CASE WHEN $1 IN ('available','pending','scheduled') THEN 0 ELSE 1 END,
					CASE WHEN $1 NOT IN ('available','pending','scheduled') THEN now()-interval '30 days' END,
					CASE WHEN $1='discarded' THEN 1 ELSE 5 END,
					CASE WHEN $1 IN ('completed','cancelled','discarded') THEN now()-interval '30 days' END)
				RETURNING id, attempt`, state, oldEvent).Scan(&id, &attempt))
			r := jobs.NewRegistry()
			orders.RegisterExpiry(r, pool)
			blocked, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := jobs.Run(blocked, pool, r); !errors.Is(err, jobs.ErrUnknownKind) {
				t.Fatalf("incompatible registry returned %v", err)
			}
			assert(t, db, `SELECT state=$2 AND attempt=$3 AND NOT EXISTS (SELECT FROM app.river_leader)
				FROM app.river_job WHERE id=$1`, id, state, attempt)

			jobs.RegisterMaintenance[review](r)
			var first string
			var firstRun *workerRun
			switch state {
			case "pending", "completed", "cancelled", "discarded":
				err := pgx.BeginFunc(ctx, app, func(tx pgx.Tx) error {
					_, err := client.JobRetryTx(ctx, tx, id)
					return err
				})
				if e, ok := errors.AsType[*pgconn.PgError](err); !ok || e.Code != pgerrcode.InsufficientPrivilege {
					t.Fatalf("application retry: expected insufficient privilege, got %v", err)
				}
				check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
					if state == "completed" {
						if _, err := tx.Exec(ctx, "LOCK TABLE app.river_job IN SHARE ROW EXCLUSIVE MODE"); err != nil {
							return err
						}
					}
					first, firstRun = elect(t, db, pool, r)
					if _, err := repair.Lock(ctx, tx, id); !errors.Is(err, repair.ErrIneligible) {
						t.Fatalf("publication repair accepted a retired local job: %v", err)
					}
					_, err := client.JobRetryTx(ctx, tx, id)
					return err
				}))
			default:
				first, firstRun = elect(t, db, pool, r)
			}
			firstRun.await(t, db, `SELECT count(*)=1 FROM app.river_job WHERE id=$1 AND state='available'
				AND attempt=$2 AND max_attempts>attempt AND finalized_at IS NULL`, id, attempt)
			firstRun.stop()

			next := jobs.NewRegistry()
			jobs.Register(next, "reviews", 1, river.WorkFunc(func(_ context.Context, job *river.Job[reviewV2]) error {
				if job.ID != id || job.Kind != "fixture_draft_review_v1" || job.Args.EventID != oldEvent {
					return river.JobCancel(errors.New("wrong review identity"))
				}
				return nil
			}))
			second, secondRun := elect(t, db, pool, next)
			if first == second {
				t.Fatal("expected a replacement leader")
			}
			secondRun.await(t, db, `SELECT count(*)=1 FROM app.river_job WHERE id=$1 AND state='completed'
				AND attempt=$2 AND attempted_by[array_upper(attempted_by,1)]=$3
				AND kind='fixture_draft_review_v1' AND args->>'event_id'=$4`, id, attempt+1, second, oldEvent)
			secondRun.stop()
		})
	}
}
