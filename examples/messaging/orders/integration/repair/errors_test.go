//go:build integration

package repair_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io/fs"
	"os"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nats-io/nats.go"

	"example.com/backend/examples/messaging/orders/integration"
	"example.com/backend/examples/messaging/orders/internal/pressure"
	"example.com/backend/examples/messaging/orders/internal/repaircmd"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs/enqueue"
	jobrepair "example.com/backend/internal/platform/jobs/repair"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func cleanupContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
}

func TestPublicationRepairDatabaseErrors(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, "../..", "orders", "app,worker")
	s := broker.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	app, err := postgres.NewPool(ctx, "orders", c.Config("orders_app"))
	check(t, err)
	t.Cleanup(app.Close)
	check(t, rehearsal.Save(ctx, app, uuid.New().String()))
	admin, err := pgx.Connect(ctx, c.AdminDSN("orders"))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = admin.Close(cleanCtx)
	})
	workerCfg := c.Config("orders_worker")
	worker, err := postgres.NewWorkerPool(ctx, "orders", workerCfg)
	check(t, err)
	t.Cleanup(worker.Close)

	a := repaircmd.Approval{
		ID: uuid.New().String(), State: "discarded", Actor: "dispatch",
		Action: "dispose", Reason: "exhausted", DependentOutcome: "owner accepted missing delivery",
	}
	var pub outbox.PublishEventV1
	check(t, admin.QueryRow(ctx, `UPDATE app.river_job SET state='discarded', finalized_at=now()
		WHERE kind=$1 RETURNING id, args`, outbox.Kind).Scan(&a.JobID, &pub))
	a.EventID = pub.EventID
	reader, err := jetstream.Open(ctx, s.Config(broker.Recovery))
	check(t, err)
	evidence, err := repair.Inspect(ctx, reader.JS, pub)
	reader.Conn.Close()
	check(t, err)
	dir := t.TempDir()
	cfg := repaircmd.Config{Postgres: workerCfg, Operator: a.Actor, ApprovalFile: dir + "/approval.json"}
	raw, err := json.Marshal(cfg)
	check(t, err)
	check(t, os.WriteFile(dir+"/config.json", raw, 0o600))
	preflight := func(t *testing.T, a repaircmd.Approval) error {
		t.Helper()
		raw, err := json.Marshal(a)
		check(t, err)
		check(t, os.WriteFile(cfg.ApprovalFile, raw, 0o600))
		runCtx, stop := context.WithTimeout(t.Context(), 30*time.Second)
		defer stop()
		_, err = repaircmd.Run(runCtx, dir+"/config.json")
		return err
	}
	requireIneligible := func(t *testing.T, err error) {
		t.Helper()
		if !errors.Is(err, repair.ErrIneligible) {
			t.Fatalf("want ineligible, got %v", err)
		}
	}
	requireSQLState := func(t *testing.T, err error, code string) {
		t.Helper()
		pgErr, ok := errors.AsType[*pgconn.PgError](err)
		if !ok || pgErr.Code != code || errors.Is(err, repair.ErrIneligible) {
			t.Fatalf("want SQLSTATE %s distinct from ineligibility, got %v", code, err)
		}
	}

	t.Run("absent job", func(t *testing.T) {
		subCtx := t.Context()
		missing := a
		missing.JobID++
		requireIneligible(t, preflight(t, missing))
		tx, err := worker.Begin(subCtx)
		check(t, err)
		defer func() { _ = postgres.Rollback(subCtx, tx) }()
		requireIneligible(t, repaircmd.Record(subCtx, tx, missing, evidence))
	})
	t.Run("malformed job arguments", func(t *testing.T) {
		subCtx := t.Context()
		_, err := admin.Exec(subCtx, `UPDATE app.river_job SET args=jsonb_set(args, '{envelope_version}', '"unknown"') WHERE id=$1`, a.JobID)
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, stop := cleanupContext(t)
			defer stop()
			_, err := admin.Exec(cleanCtx, "UPDATE app.river_job SET args=$1 WHERE id=$2", pub, a.JobID)
			check(t, err)
		})
		requireIneligible(t, preflight(t, a))
	})
	t.Run("preflight query failures", func(t *testing.T) {
		for _, table := range []string{"river_job", "draft_request"} {
			t.Run(table, func(t *testing.T) {
				subCtx := t.Context()
				_, err := admin.Exec(subCtx, "ALTER TABLE app."+table+" RENAME TO unavailable")
				check(t, err)
				t.Cleanup(func() {
					cleanCtx, stop := cleanupContext(t)
					defer stop()
					_, err := admin.Exec(cleanCtx, "ALTER TABLE app.unavailable RENAME TO "+table)
					check(t, err)
				})
				requireSQLState(t, preflight(t, a), pgerrcode.UndefinedTable)
			})
		}
	})
	t.Run("conflicting job lock", func(t *testing.T) {
		subCtx := t.Context()
		holder, err := admin.Begin(subCtx)
		check(t, err)
		defer func() { _ = postgres.Rollback(subCtx, holder) }()
		_, err = holder.Exec(subCtx, "SELECT id FROM app.river_job WHERE id=$1 FOR UPDATE", a.JobID)
		check(t, err)
		tx, err := worker.Begin(subCtx)
		check(t, err)
		defer func() { _ = postgres.Rollback(subCtx, tx) }()
		requireSQLState(t, repaircmd.Record(subCtx, tx, a, evidence), pgerrcode.LockNotAvailable)
	})
	t.Run("disposition query failure", func(t *testing.T) {
		subCtx := t.Context()
		tx, err := admin.Begin(subCtx)
		check(t, err)
		defer func() { _ = postgres.Rollback(subCtx, tx) }()
		_, err = tx.Exec(subCtx, "ALTER TABLE app.publication_repair RENAME TO unavailable")
		check(t, err)
		requireSQLState(t, repaircmd.Record(subCtx, tx, a, evidence), pgerrcode.UndefinedTable)
	})
	for _, action := range []string{"inspect", "dispose"} {
		t.Run(action+" requires inspection", func(t *testing.T) {
			subCtx := t.Context()
			tx, err := worker.Begin(subCtx)
			check(t, err)
			defer func() { _ = postgres.Rollback(subCtx, tx) }()
			request := a
			request.Action = action
			reconstructed := repair.Evidence{Created: evidence.Created, First: evidence.First, Last: evidence.Last}
			requireIneligible(t, repaircmd.Record(subCtx, tx, request, reconstructed))
		})
	}
	client, err := enqueue.NewInserter()
	check(t, err)
	t.Run("cleared confirmation", func(t *testing.T) {
		subCtx := t.Context()
		tx, err := admin.Begin(subCtx)
		check(t, err)
		defer func() { _ = postgres.Rollback(subCtx, tx) }()
		_, err = tx.Exec(subCtx, `UPDATE app.river_job SET metadata='{"publication":{"stream":"ORDERS","sequence":1}}' WHERE id=$1`, a.JobID)
		check(t, err)
		locked, err := repair.Lock(subCtx, tx, a.JobID)
		check(t, err)
		if !locked.Confirmed {
			t.Fatal("missed prior confirmation")
		}
		locked.Confirmed = false
		requireIneligible(t, locked.Retry(subCtx, client, evidence))
	})
	t.Run("retry transaction closed", func(t *testing.T) {
		subCtx := t.Context()
		tx, err := worker.Begin(subCtx)
		check(t, err)
		defer func() { _ = postgres.Rollback(subCtx, tx) }()
		locked, err := repair.Lock(subCtx, tx, a.JobID)
		check(t, err)
		check(t, tx.Rollback(subCtx))
		err = locked.Retry(subCtx, client, evidence)
		if !errors.Is(err, pgx.ErrTxClosed) || errors.Is(err, repair.ErrIneligible) {
			t.Fatalf("want closed transaction distinct from ineligibility, got %v", err)
		}
	})
	t.Run("nil_client_fails_closed", func(t *testing.T) {
		subCtx := t.Context()
		tx, err := worker.Begin(subCtx)
		check(t, err)
		defer func() { _ = postgres.Rollback(subCtx, tx) }()
		locked, err := repair.Lock(subCtx, tx, a.JobID)
		check(t, err)
		err = locked.Retry(subCtx, nil, evidence)
		if !errors.Is(err, jobrepair.ErrInvalid) || errors.Is(err, repair.ErrIneligible) {
			t.Fatalf("want jobrepair.ErrInvalid distinct from repair.ErrIneligible, got %v", err)
		}
	})
	t.Run("attempt_exceeds_max_attempts_rolls_back_savepoint", func(t *testing.T) {
		subCtx := t.Context()
		var origAttempt, origMaxAttempts int
		check(t, admin.QueryRow(subCtx, `SELECT attempt, max_attempts FROM app.river_job WHERE id=$1`, a.JobID).Scan(&origAttempt, &origMaxAttempts))
		_, err := admin.Exec(subCtx, `UPDATE app.river_job SET attempt=2, max_attempts=1 WHERE id=$1`, a.JobID)
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, stop := cleanupContext(t)
			defer stop()
			_, err := admin.Exec(cleanCtx, `UPDATE app.river_job SET attempt=$1, max_attempts=$2 WHERE id=$3`, origAttempt, origMaxAttempts, a.JobID)
			check(t, err)
		})
		tx, err := worker.Begin(subCtx)
		check(t, err)
		defer func() { _ = postgres.Rollback(subCtx, tx) }()
		locked, err := repair.Lock(subCtx, tx, a.JobID)
		check(t, err)
		requireIneligible(t, locked.Retry(subCtx, client, evidence))
		var unchanged bool
		check(t, tx.QueryRow(subCtx, `SELECT state='discarded' AND finalized_at IS NOT NULL AND attempt=2 AND max_attempts=1
			FROM app.river_job WHERE id=$1`, a.JobID).Scan(&unchanged))
		if !unchanged {
			t.Fatal("failed postcondition left app.river_job mutated inside caller transaction")
		}
		check(t, tx.Commit(subCtx))
		check(t, admin.QueryRow(subCtx, `SELECT state='discarded' AND finalized_at IS NOT NULL AND attempt=2 AND max_attempts=1
			FROM app.river_job WHERE id=$1`, a.JobID).Scan(&unchanged))
		if !unchanged {
			t.Fatal("committing caller transaction persisted invalid river_job retry mutation")
		}
	})

	t.Run("prior_accepted_veto_after_stream_purge", func(t *testing.T) {
		subCtx := t.Context()
		publisher, err := jetstream.Open(subCtx, s.Config(broker.Publisher))
		check(t, err)
		t.Cleanup(publisher.Conn.Close)
		provisioner, err := jetstream.Open(subCtx, s.Config(broker.Provisioner))
		check(t, err)
		t.Cleanup(provisioner.Conn.Close)
		recReader, err := jetstream.Open(subCtx, s.Config(broker.Recovery))
		check(t, err)
		t.Cleanup(recReader.Conn.Close)

		recordInTx := func(approval repaircmd.Approval, ev repair.Evidence, expectCommit bool) {
			t.Helper()
			tx, err := worker.Begin(subCtx)
			check(t, err)
			defer func() { _ = postgres.Rollback(subCtx, tx) }()
			err = repaircmd.Record(subCtx, tx, approval, ev)
			if !expectCommit {
				requireIneligible(t, err)
				check(t, tx.Rollback(subCtx))
				return
			}
			check(t, err)
			check(t, tx.Commit(subCtx))
		}

		newDiscarded := func() (int64, outbox.PublishEventV1) {
			t.Helper()
			key := uuid.New().String()
			check(t, rehearsal.Save(subCtx, app, key))
			var jobID int64
			var jobPub outbox.PublishEventV1
			check(t, admin.QueryRow(subCtx, `UPDATE app.river_job j
				SET state='discarded', attempt=1, max_attempts=1, finalized_at=now()
				FROM app.draft_request d
				WHERE d.idempotency_key=$1 AND j.id=d.publication_job_id
				RETURNING j.id, j.args`, key).Scan(&jobID, &jobPub))
			return jobID, jobPub
		}

		acceptedJobID, acceptedPub := newDiscarded()
		msg, err := acceptedPub.Message()
		check(t, err)
		ack, err := publisher.Publish(subCtx, acceptedPub.Destination, &nats.Msg{
			Subject: msg.Subject, Header: msg.Header, Data: msg.Data,
		})
		check(t, err)
		if ack.Sequence == 0 {
			t.Fatal("expected broker to accept publication")
		}
		beforePurge, err := repair.Inspect(subCtx, recReader.JS, acceptedPub)
		check(t, err)
		if beforePurge.Accepted == 0 {
			t.Fatal("expected inspect to observe accepted sequence before purge")
		}
		inspectApproval := repaircmd.Approval{
			ID: uuid.New().String(), JobID: acceptedJobID, EventID: acceptedPub.EventID,
			State: "discarded", Attempt: 1, Actor: "dispatch", Action: "inspect", Reason: "pre-purge check",
		}
		recordInTx(inspectApproval, beforePurge, true)

		ordersStream, err := provisioner.JS.Stream(subCtx, "ORDERS")
		check(t, err)
		check(t, ordersStream.Purge(subCtx))
		afterPurge, err := repair.Inspect(subCtx, recReader.JS, acceptedPub)
		check(t, err)
		if afterPurge.Accepted != 0 {
			t.Fatalf("expected purged stream to report accepted=0, got %d", afterPurge.Accepted)
		}

		retryApproval := inspectApproval
		retryApproval.ID = uuid.New().String()
		retryApproval.Action = "retry"
		retryApproval.DependentOutcome = "subscriber pending"
		recordInTx(retryApproval, afterPurge, false)
		var vetoed bool
		check(t, admin.QueryRow(subCtx, `SELECT state='discarded'
			AND NOT EXISTS (SELECT FROM app.publication_repair WHERE job_id=$1 AND action='retry')
			FROM app.river_job WHERE id=$1`, acceptedJobID).Scan(&vetoed))
		if !vetoed {
			t.Fatal("prior accepted history failed to veto post-purge retry")
		}

		disposeApproval := retryApproval
		disposeApproval.ID = uuid.New().String()
		disposeApproval.Action = "dispose"
		disposeApproval.DependentOutcome = "already accepted prior to purge"
		recordInTx(disposeApproval, afterPurge, true)

		followUp := inspectApproval
		followUp.ID = uuid.New().String()
		recordInTx(followUp, afterPurge, false)

		confirmedJobID, confirmedPub := newDiscarded()
		_, err = admin.Exec(subCtx, `UPDATE app.river_job SET metadata='{"publication":{"stream":"ORDERS","sequence":1}}' WHERE id=$1`, confirmedJobID)
		check(t, err)
		ev2, err := repair.Inspect(subCtx, recReader.JS, confirmedPub)
		check(t, err)
		if ev2.Accepted != 0 {
			t.Fatalf("expected accepted=0 for unpublished job, got %d", ev2.Accepted)
		}
		metaInspect := repaircmd.Approval{
			ID: uuid.New().String(), JobID: confirmedJobID, EventID: confirmedPub.EventID,
			State: "discarded", Attempt: 1, Actor: "dispatch", Action: "inspect", Reason: "metadata audit",
		}
		recordInTx(metaInspect, ev2, true)
		_, err = admin.Exec(subCtx, `UPDATE app.river_job SET metadata='{}' WHERE id=$1`, confirmedJobID)
		check(t, err)
		metaRetry := metaInspect
		metaRetry.ID = uuid.New().String()
		metaRetry.Action = "retry"
		metaRetry.DependentOutcome = "retry after metadata cleared"
		recordInTx(metaRetry, ev2, false)
	})
}

func TestPressureSampleDisposeAndOverdue(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, "../..", "orders", "app,worker")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	app, err := postgres.NewPool(ctx, "orders", c.Config("orders_app"))
	check(t, err)
	t.Cleanup(app.Close)
	admin, err := pgx.Connect(ctx, c.AdminDSN("orders"))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = admin.Close(cleanCtx)
	})

	check(t, rehearsal.Save(ctx, app, uuid.New().String()))
	var pubJobID int64
	var eventID string
	var binding []byte
	check(t, admin.QueryRow(ctx, `UPDATE app.river_job j
		SET state='discarded', attempt=1, max_attempts=1, finalized_at=now()
		FROM app.draft_request d
		WHERE j.id=d.publication_job_id
		RETURNING j.id, d.event_id::text, d.publication_binding`).Scan(&pubJobID, &eventID, &binding))

	sampleDir := t.TempDir()
	probePath := sampleDir + "/probe.json"
	statusPath := sampleDir + "/status.json"
	cfgPath := sampleDir + "/pressure.json"
	probeData, err := json.Marshal(map[string]any{
		"ObservedAt": time.Now().UTC(), "FreeBytes": int64(1 << 30), "WALBytes": int64(1 << 20),
	})
	check(t, err)
	check(t, os.WriteFile(probePath, probeData, 0o600))
	cfgData, err := json.Marshal(map[string]any{
		"ProbeFile": probePath, "StatusFile": statusPath,
		"IntervalMS": int64(20), "FreshMS": int64(15000), "MaxAgeMS": int64(60000),
		"ReserveBytes": int64(1 << 20), "MarginBytes": int64(1 << 20),
		"MaxWALBytes": int64(1 << 30), "WALMarginBytes": int64(1 << 20),
		"CloseBacklog": 8, "ReopenBacklog": 2,
		"Replicas": 1, "OtherConnections": 1, "ReserveConnections": 1,
	})
	check(t, err)
	check(t, os.WriteFile(cfgPath, cfgData, 0o600))
	t.Setenv("ORDERS_PRESSURE_CONFIG", cfgPath)
	gate, err := pressure.Start(ctx, c.Config("orders_app"), 4)
	check(t, err)
	t.Cleanup(gate.Close)

	type snapshot struct {
		SampledAt    time.Time
		PendingBytes int64
		Pending      int
		Completed    int
		Scheduled    int
		Overdue      int
		OldestMS     int64
		OverdueMS    int64
	}
	awaitSample := func(desc string, match func(snapshot) bool) snapshot {
		t.Helper()
		waitCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		pendingErr := errors.New("waiting for sample")
		var last snapshot
		s, err := backoff.Retry(waitCtx, func() (snapshot, error) {
			raw, err := os.ReadFile(statusPath)
			if errors.Is(err, fs.ErrNotExist) {
				return snapshot{}, pendingErr
			}
			if err != nil {
				return snapshot{}, backoff.Permanent(err)
			}
			var cur snapshot
			if err := json.Unmarshal(raw, &cur); err != nil {
				return snapshot{}, pendingErr
			}
			last = cur
			if match(cur) {
				return cur, nil
			}
			return cur, pendingErr
		}, backoff.WithBackOff(backoff.NewConstantBackOff(15*time.Millisecond)), backoff.WithMaxElapsedTime(0))
		if err != nil {
			t.Fatalf("%s: last=%+v err=%v", desc, last, err)
		}
		return s
	}

	awaitSample("initial pending publication and future expiry", func(s snapshot) bool {
		return s.Pending == 1 && s.Completed == 0 && s.Scheduled == 1 && s.Overdue == 0 &&
			s.OverdueMS == 0 && s.OldestMS > 0 && s.PendingBytes > 0
	})

	_, err = admin.Exec(ctx, `UPDATE app.river_job SET scheduled_at = now() - interval '5 seconds' WHERE kind='order_draft_expiry_v1'`)
	check(t, err)
	awaitSample("overdue expiry job counted", func(s snapshot) bool {
		return s.Scheduled == 0 && s.Overdue == 1 && s.OverdueMS >= 4000
	})

	_, err = admin.Exec(ctx, `INSERT INTO app.publication_repair
		(approval_id, job_id, event_id, binding, prior_state, attempt, actor, action, reason,
		 dependent_outcome, stream_created_at, first_seq, last_seq, accepted_seq, confirmed_metadata)
		VALUES ($1,$2,$3,$4,'discarded',1,'dispatch','inspect','audit','',now(),0,0,0,false)`,
		uuid.New().String(), pubJobID, eventID, binding)
	check(t, err)
	afterInspect := time.Now().UTC()
	got := awaitSample("inspect repair does not clear pending", func(s snapshot) bool {
		return s.SampledAt.After(afterInspect)
	})
	if got.Pending != 1 || got.OldestMS <= 0 {
		t.Fatalf("inspect repair unexpectedly cleared pending count: %+v", got)
	}

	_, err = admin.Exec(ctx, `INSERT INTO app.publication_repair
		(approval_id, job_id, event_id, binding, prior_state, attempt, actor, action, reason,
		 dependent_outcome, stream_created_at, first_seq, last_seq, accepted_seq, confirmed_metadata)
		VALUES ($1,$2,$3,$4,'discarded',1,'dispatch','dispose','accepted','owner accepted',now(),0,0,0,false)`,
		uuid.New().String(), pubJobID, eventID, binding)
	check(t, err)
	awaitSample("dispose repair clears pending publication", func(s snapshot) bool {
		return s.Pending == 0 && s.OldestMS == 0
	})
}
