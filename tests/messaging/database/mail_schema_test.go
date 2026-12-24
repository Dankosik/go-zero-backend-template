//go:build integration

package database_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/resend"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/pgtest"
)

const (
	eventMailRoot        = "../../../examples/invitations/events/mail"
	pendingConstraintDef = "CHECK (((status <> 'pending'::text) OR ((attempt_count = 0) AND (uncertain_since IS NULL))))"

	detectContradictoryPendingSQL = `SELECT d.delivery_id::text, d.delivery_key, d.source_kind, d.source_id::text,
		d.status, d.attempt_count, d.first_attempted_at, d.last_attempted_at,
		d.uncertain_since, d.dedupe_scope,
		d.request_sha256 IS NOT NULL AS has_request_hash,
		d.provider_name, d.provider_message_id, d.last_error_code,
		d.send_by, d.river_job_id,
		j.id AS matched_job_id, j.state::text AS job_state, j.attempt AS job_attempt,
		j.max_attempts, j.finalized_at AS job_finalized_at,
		(SELECT count(*) FROM app.river_job r
		 WHERE r.kind = 'mail_send_v1' AND r.queue = 'mail'
		   AND r.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		   AND r.state = 'running') AS running_jobs,
		(SELECT count(*) FROM app.mail_delivery_recovery r
		 WHERE r.delivery_id = d.delivery_id) AS recovery_decisions
	FROM app.mail_deliveries d
	LEFT JOIN LATERAL (
		SELECT id, state, attempt, max_attempts, finalized_at
		FROM app.river_job
		WHERE kind = 'mail_send_v1' AND queue = 'mail'
		  AND args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		ORDER BY (id = d.river_job_id) DESC NULLS LAST, id DESC LIMIT 1
	) j ON true
	WHERE d.status = 'pending'
	  AND (d.attempt_count > 0 OR d.uncertain_since IS NOT NULL)
	ORDER BY d.created_at, d.delivery_id`

	quarantineContradictoryPendingSQL = `WITH quarantined AS (
		UPDATE app.mail_deliveries
		SET status = 'needs_reconciliation',
			uncertain_since = COALESCE(uncertain_since, last_attempted_at, first_attempted_at, clock_timestamp()),
			last_error_code = COALESCE(last_error_code, 'mail_reconciliation_required'),
			finalized_at = COALESCE(finalized_at, clock_timestamp())
		WHERE delivery_id = $1
		  AND status = 'pending'
		  AND (attempt_count > 0 OR uncertain_since IS NOT NULL)
		  AND NOT EXISTS (
			  SELECT 1 FROM app.river_job r
			  WHERE r.kind = 'mail_send_v1' AND r.queue = 'mail'
				AND r.args @> jsonb_build_object('delivery_id', app.mail_deliveries.delivery_id::text)
				AND r.state = 'running'
		  )
		RETURNING delivery_id
	)
	UPDATE app.river_job j
	SET state = 'cancelled',
		finalized_at = clock_timestamp()
	FROM quarantined q
	WHERE j.kind = 'mail_send_v1' AND j.queue = 'mail'
	  AND j.args @> jsonb_build_object('delivery_id', q.delivery_id::text)
	  AND j.state IN ('available', 'scheduled', 'retryable', 'pending')`
)

type detectedPendingRow struct {
	deliveryID        string
	attemptCount      int64
	uncertainSince    *time.Time
	matchedJobID      *int64
	runningJobs       int64
	recoveryDecisions int64
}

func scanContradictoryPending(t *testing.T, ctx context.Context, db *pgx.Conn) []detectedPendingRow {
	t.Helper()
	rows, err := db.Query(ctx, detectContradictoryPendingSQL)
	check(t, err)
	defer rows.Close()
	var out []detectedPendingRow
	for rows.Next() {
		var (
			r                                 detectedPendingRow
			deliveryKey, sourceKind, sourceID string
			status                            string
			firstAttempted, lastAttempted     *time.Time
			dedupeScope                       *string
			hasRequestHash                    bool
			providerName, providerMsgID       *string
			lastErrorCode                     *string
			sendBy                            time.Time
			riverJobID                        *int64
			jobState                          *string
			jobAttempt, jobMaxAttempts        *int
			jobFinalizedAt                    *time.Time
		)
		check(t, rows.Scan(
			&r.deliveryID, &deliveryKey, &sourceKind, &sourceID,
			&status, &r.attemptCount, &firstAttempted, &lastAttempted,
			&r.uncertainSince, &dedupeScope,
			&hasRequestHash,
			&providerName, &providerMsgID, &lastErrorCode,
			&sendBy, &riverJobID,
			&r.matchedJobID, &jobState, &jobAttempt,
			&jobMaxAttempts, &jobFinalizedAt,
			&r.runningJobs, &r.recoveryDecisions,
		))
		if status != "pending" {
			t.Fatalf("detection query returned non-pending row %s with status %q", r.deliveryID, status)
		}
		out = append(out, r)
	}
	check(t, rows.Err())
	return out
}

func quarantinePendingRow(t *testing.T, ctx context.Context, pool *pgxpool.Pool, deliveryID string) {
	t.Helper()
	check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '1s'`); err != nil {
			return err
		}
		var (
			lockedID       string
			lockedStatus   string
			lockedAttempts int64
			lockedUncert   *time.Time
		)
		if err := tx.QueryRow(ctx, `SELECT delivery_id::text, status, attempt_count, uncertain_since
			FROM app.mail_deliveries
			WHERE delivery_id = $1
			FOR UPDATE`, deliveryID).Scan(&lockedID, &lockedStatus, &lockedAttempts, &lockedUncert); err != nil {
			return err
		}
		lockRows, err := tx.Query(ctx, `SELECT id, state::text, attempt
			FROM app.river_job
			WHERE kind = 'mail_send_v1' AND queue = 'mail'
			  AND args @> jsonb_build_object('delivery_id', $1::text)
			ORDER BY id ASC
			FOR UPDATE`, deliveryID)
		if err != nil {
			return err
		}
		for lockRows.Next() {
			var (
				jobID      int64
				jobState   string
				jobAttempt int
			)
			if err := lockRows.Scan(&jobID, &jobState, &jobAttempt); err != nil {
				lockRows.Close()
				return err
			}
		}
		lockRows.Close()
		if err := lockRows.Err(); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, quarantineContradictoryPendingSQL, deliveryID)
		return err
	}))
}

type mailSchemaVariant struct {
	name       string
	owner      string
	roles      string
	roleList   []string
	dir        string
	verifyFile string
	extension  string
	inserter   string
	worker     string
}

func mailSchemaVariants() []mailSchemaVariant {
	return []mailSchemaVariant{
		{
			name:       "booking_jobs",
			owner:      "booking",
			roles:      "app,worker",
			roleList:   []string{"app", "worker"},
			dir:        "../../../examples/booking/migrations",
			verifyFile: "../../../examples/booking/verify.sql",
			extension:  "../../../examples/booking/jobs",
			inserter:   "booking_app",
			worker:     "booking_worker",
		},
		{
			name:       "invitations_jobs",
			owner:      "invitations",
			roles:      "app,worker",
			roleList:   []string{"app", "worker"},
			dir:        "../../../examples/invitations/migrations",
			verifyFile: "../../../examples/invitations/verify.sql",
			extension:  "../../../examples/invitations/jobs",
			inserter:   "invitations_app",
			worker:     "invitations_worker",
		},
		{
			name:       "invitations_event_mail",
			owner:      "mail",
			roles:      "worker",
			roleList:   []string{"worker"},
			dir:        eventMailRoot + "/migrations",
			verifyFile: eventMailRoot + "/verify.sql",
			inserter:   "mail_worker",
			worker:     "mail_worker",
		},
	}
}

func assertSQL(t *testing.T, ctx context.Context, c *pgx.Conn, query string, args ...any) {
	t.Helper()
	var ok bool
	check(t, c.QueryRow(ctx, query, args...).Scan(&ok))
	if !ok {
		t.Fatalf("failed assertion: %s", query)
	}
}

func requirePendingConstraintViolation(t *testing.T, ctx context.Context, db *pgx.Conn, action string, wantValidated bool, err error) string {
	t.Helper()
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok || pgErr.Code != "23514" {
		t.Fatalf("%s: got err=%v (SQLSTATE %q), want check_violation (23514)", action, err, state(err))
	}
	if pgErr.TableName != "mail_deliveries" || pgErr.ConstraintName == "" {
		t.Fatalf("%s: unexpected constraint metadata table=%q constraint=%q", action, pgErr.TableName, pgErr.ConstraintName)
	}
	var (
		def        string
		validated  bool
		deferrable bool
	)
	if err := db.QueryRow(ctx, `SELECT pg_get_constraintdef(oid), convalidated, condeferrable
		FROM pg_catalog.pg_constraint
		WHERE conrelid = 'app.mail_deliveries'::regclass
			AND contype = 'c'
			AND conname = $1`, pgErr.ConstraintName).Scan(&def, &validated, &deferrable); err != nil {
		t.Fatalf("%s: inspect constraint %q: %v", action, pgErr.ConstraintName, err)
	}
	wantDef := pendingConstraintDef
	if !wantValidated {
		wantDef += " NOT VALID"
	}
	if validated != wantValidated || deferrable || def != wantDef {
		t.Fatalf("%s: constraint %q validated=%t deferrable=%t def=%q, want validated=%t deferrable=false def=%q",
			action, pgErr.ConstraintName, validated, deferrable, def, wantValidated, wantDef)
	}
	return pgErr.ConstraintName
}

func TestMailPendingInvariant(t *testing.T) {
	c := pgtest.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	for _, variant := range mailSchemaVariants() {
		t.Run(variant.name, func(t *testing.T) {
			c.Prepare(t, variant.owner, variant.roles)
			opts := migrate.Options{
				Owner:      variant.owner,
				Roles:      variant.roleList,
				River:      jobsmigrate.River{},
				Dir:        variant.dir,
				VerifyFile: variant.verifyFile,
				Extension:  variant.extension,
				Config:     c.Config(variant.owner + "_migrator"),
			}
			applied, err := migrate.Run(ctx, opts)
			check(t, err)
			if applied == 0 {
				t.Fatalf("expected initial migrations for %s, got applied=0", variant.name)
			}
			reapplied, err := migrate.Run(ctx, opts)
			check(t, err)
			if reapplied != 0 {
				t.Fatalf("expected idempotent rerun for %s, got applied=%d", variant.name, reapplied)
			}

			inserter := connect(t, c.DSN(variant.inserter))
			worker := connect(t, c.DSN(variant.worker))

			insertPending := func(t *testing.T, prefix string) uuid.UUID {
				t.Helper()
				id := uuid.Must(uuid.NewV7())
				src := uuid.Must(uuid.NewV7())
				_, err := inserter.Exec(ctx, `INSERT INTO app.mail_deliveries
					(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
					VALUES ($1, $2, 'invitation', $3, 'invitation', 1, $4)`,
					id, prefix+":"+id.String(), src, time.Now().UTC().Add(time.Hour))
				check(t, err)
				assertSQL(t, ctx, worker, `SELECT status = 'pending' AND attempt_count = 0 AND uncertain_since IS NULL
					FROM app.mail_deliveries WHERE delivery_id = $1`, id)
				return id
			}

			_, err = inserter.Exec(ctx, `INSERT INTO app.mail_deliveries
				(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by, attempt_count)
				VALUES ($1, $2, 'invitation', $3, 'invitation', 1, $4, 1)`,
				uuid.Must(uuid.NewV7()), "denied-insert:"+uuid.Must(uuid.NewV7()).String(),
				uuid.Must(uuid.NewV7()), time.Now().UTC().Add(time.Hour))
			if state(err) != "42501" {
				t.Fatalf("insert attempt_count as %s: got SQLSTATE %q, want 42501", variant.inserter, state(err))
			}

			var attemptConstraint, uncertainConstraint string
			t.Run("reject_positive_attempt_count", func(t *testing.T) {
				id := insertPending(t, "attempt")
				_, err := worker.Exec(ctx, `UPDATE app.mail_deliveries
					SET attempt_count = 1
					WHERE delivery_id = $1`, id)
				attemptConstraint = requirePendingConstraintViolation(t, ctx, worker, "pending_positive_attempt_count", true, err)
				assertSQL(t, ctx, worker, `SELECT status = 'pending' AND attempt_count = 0 AND uncertain_since IS NULL
					FROM app.mail_deliveries WHERE delivery_id = $1`, id)
			})

			t.Run("reject_non_null_uncertain_since", func(t *testing.T) {
				id := insertPending(t, "uncertain")
				_, err := worker.Exec(ctx, `UPDATE app.mail_deliveries
					SET uncertain_since = now()
					WHERE delivery_id = $1`, id)
				uncertainConstraint = requirePendingConstraintViolation(t, ctx, worker, "pending_non_null_uncertain_since", true, err)
				assertSQL(t, ctx, worker, `SELECT status = 'pending' AND attempt_count = 0 AND uncertain_since IS NULL
					FROM app.mail_deliveries WHERE delivery_id = $1`, id)
			})

			t.Run("allowed_transitions_outside_pending", func(t *testing.T) {
				if attemptConstraint != "" && uncertainConstraint != "" && attemptConstraint != uncertainConstraint {
					t.Fatalf("mismatched pending constraints: attempt=%q uncertain=%q", attemptConstraint, uncertainConstraint)
				}
				deliveryID := insertPending(t, "transitions")
				reqHash := bytes.Repeat([]byte{0xab}, 32)
				attempt1 := uuid.Must(uuid.NewV7())
				_, err := worker.Exec(ctx, `UPDATE app.mail_deliveries
					SET status = 'dispatching',
						request_sha256 = $2,
						active_attempt_id = $3,
						attempt_count = attempt_count + 1,
						first_attempted_at = now(),
						last_attempted_at = now()
					WHERE delivery_id = $1`, deliveryID, reqHash, attempt1)
				check(t, err)

				_, err = worker.Exec(ctx, `UPDATE app.mail_deliveries
					SET status = 'retryable',
						active_attempt_id = NULL,
						last_error_code = 'mail_unavailable'
					WHERE delivery_id = $1`, deliveryID)
				check(t, err)

				_, err = worker.Exec(ctx, `UPDATE app.mail_deliveries
					SET status = 'pending',
						last_error_code = NULL
					WHERE delivery_id = $1`, deliveryID)
				if got := requirePendingConstraintViolation(t, ctx, worker, "retryable_back_to_pending", true, err); attemptConstraint != "" && got != attemptConstraint {
					t.Fatalf("retryable_back_to_pending constraint=%q, want %q", got, attemptConstraint)
				}

				attempt2 := uuid.Must(uuid.NewV7())
				_, err = worker.Exec(ctx, `UPDATE app.mail_deliveries
					SET status = 'dispatching',
						active_attempt_id = $2,
						attempt_count = attempt_count + 1,
						last_attempted_at = now()
					WHERE delivery_id = $1`, deliveryID, attempt2)
				check(t, err)

				_, err = worker.Exec(ctx, `UPDATE app.mail_deliveries
					SET status = 'uncertain',
						active_attempt_id = NULL,
						uncertain_since = now(),
						last_error_code = 'mail_unconfirmed'
					WHERE delivery_id = $1`, deliveryID)
				check(t, err)

				_, err = worker.Exec(ctx, `UPDATE app.mail_deliveries
					SET status = 'pending',
						attempt_count = 0,
						last_error_code = NULL
					WHERE delivery_id = $1`, deliveryID)
				if got := requirePendingConstraintViolation(t, ctx, worker, "uncertain_back_to_pending", true, err); attemptConstraint != "" && got != attemptConstraint {
					t.Fatalf("uncertain_back_to_pending constraint=%q, want %q", got, attemptConstraint)
				}

				_, err = worker.Exec(ctx, `UPDATE app.mail_deliveries
					SET status = 'needs_reconciliation',
						last_error_code = 'mail_reconciliation_required',
						finalized_at = now()
					WHERE delivery_id = $1`, deliveryID)
				check(t, err)

				_, err = worker.Exec(ctx, `UPDATE app.mail_deliveries
					SET status = 'accepted',
						provider_name = 'resend',
						provider_message_id = 'msg-1',
						provider_replayed = false,
						last_error_code = NULL,
						accepted_at = now()
					WHERE delivery_id = $1`, deliveryID)
				check(t, err)

				assertSQL(t, ctx, worker, `SELECT status = 'accepted' AND attempt_count = 2 AND uncertain_since IS NOT NULL
					FROM app.mail_deliveries WHERE delivery_id = $1`, deliveryID)
			})
		})
	}
}

func countMigrations(t *testing.T, srcDir string) int {
	t.Helper()
	entries, err := os.ReadDir(srcDir)
	check(t, err)
	total := 0
	for _, entry := range entries {
		verText, _, ok := strings.Cut(entry.Name(), "_")
		if !ok {
			continue
		}
		_, err := strconv.Atoi(verText)
		check(t, err)
		total++
	}
	return total
}

func copyMigrationsUpTo(t *testing.T, srcDir string, maxVersion int) string {
	t.Helper()
	dst := filepath.Join(t.TempDir(), "migrations")
	check(t, os.MkdirAll(dst, 0o755))
	entries, err := os.ReadDir(srcDir)
	check(t, err)
	copied := 0
	for _, entry := range entries {
		verText, _, ok := strings.Cut(entry.Name(), "_")
		if !ok {
			continue
		}
		ver, err := strconv.Atoi(verText)
		check(t, err)
		if ver > maxVersion {
			continue
		}
		check(t, os.WriteFile(filepath.Join(dst, entry.Name()), read(t, filepath.Join(srcDir, entry.Name())), 0o644))
		copied++
	}
	if copied != maxVersion {
		t.Fatalf("copied %d migrations up to %d from %s", copied, maxVersion, srcDir)
	}
	return dst
}

func eventMailReleaseBundle(t *testing.T, c *pgtest.Cluster, root string) func() *exec.Cmd {
	t.Helper()
	check(t, os.CopyFS(filepath.Join(root, "migrations"), os.DirFS(filepath.Join(eventMailRoot, "migrations"))))
	check(t, os.WriteFile(filepath.Join(root, "verify.sql"), read(t, filepath.Join(eventMailRoot, "verify.sql")), 0o644))
	cmd := c.MigrationFrom(t, eventMailRoot, root, "mail")
	plan := exec.CommandContext(t.Context(), cmd.Path, "--plan")
	plan.Dir = root
	raw, err := plan.Output()
	check(t, err)
	var m map[string]any
	check(t, json.Unmarshal(raw, &m))

	entries, err := os.ReadDir(filepath.Join(root, "migrations"))
	check(t, err)
	var files []map[string]any
	for _, entry := range entries {
		verText, _, _ := strings.Cut(entry.Name(), "_")
		ver, err := strconv.Atoi(verText)
		check(t, err)
		files = append(files, map[string]any{
			"name":    entry.Name(),
			"version": ver,
			"sha256":  hash(read(t, filepath.Join(root, "migrations", entry.Name()))),
		})
	}
	revision, image := strings.Repeat("b", 40), hash([]byte("mail-image"))
	m["owner"], m["target"], m["revision"], m["image"] = "mail", "mail/mail", revision, image
	m["binary"], m["check"], m["files"] = hash(read(t, cmd.Path)), hash(read(t, filepath.Join(root, "verify.sql"))), files
	data, err := json.Marshal(m)
	check(t, err)
	write(t, filepath.Join(root, "manifest.json"), string(data))
	return func() *exec.Cmd {
		runCmd := c.MigrationFrom(t, eventMailRoot, root, "mail")
		runCmd.Args = append(runCmd.Args, "--release", revision, image, hash(data))
		return runCmd
	}
}

func enqueueEventMail(t *testing.T, ctx context.Context, pool *pgxpool.Pool, key string, sendBy time.Time) string {
	t.Helper()
	inserter, err := jobenqueue.NewInserter()
	check(t, err)
	var deliveryID string
	check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		id, created, err := mailenqueue.RecordTx(ctx, tx, inserter, mailenqueue.Spec{
			DeliveryKey:     key,
			SourceKind:      "invitation",
			SourceID:        uuid.Must(uuid.NewV7()).String(),
			TemplateName:    "invitation",
			TemplateVersion: 1,
			SendBy:          sendBy,
		})
		if err != nil {
			return err
		}
		if !created {
			return errors.New("delivery already existed")
		}
		deliveryID = id
		return nil
	}))
	return deliveryID
}

func runMailWorkerUntil(t *testing.T, ctx context.Context, admin *pgx.Conn, pool *pgxpool.Pool, transport mailworker.Transport, cond string, args ...any) {
	t.Helper()
	reg := jobs.NewRegistry()
	reg.SetStopBudget(mailworker.DefaultSoftStop, mailworker.DefaultDrain)
	jobs.Register(reg, mailenqueue.Queue, 2, &mailworker.Worker{
		Pool:      pool,
		Transport: transport,
		Prepare: func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Ready("guest@example.test", mailtemplate.Rendered{
				Subject: "Invitation",
				Text:    "Hello",
				HTML:    "<p>Hello</p>",
			}), nil
		},
		PrepareTimeout: time.Second,
		SendTimeout:    2 * time.Second,
	})
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- jobs.Run(runCtx, pool, reg) }()
	joined := false
	defer func() {
		stop()
		if !joined {
			check(t, <-done)
		}
	}()
	deadline := time.Now().Add(15 * time.Second)
	for {
		var matched bool
		check(t, admin.QueryRow(ctx, cond, args...).Scan(&matched))
		if matched {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("condition did not converge: %s", cond)
		}
		select {
		case err := <-done:
			joined = true
			t.Fatalf("mail worker exited before convergence: %v", err)
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func TestEventMailPendingUpgrade(t *testing.T) {
	t.Run("populated_clean_locks_and_delivery", func(t *testing.T) {
		c := pgtest.Start(t)
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()

		c.Prepare(t, "mail", "worker")
		v7Dir := copyMigrationsUpTo(t, filepath.Join(eventMailRoot, "migrations"), 7)
		applied, err := migrate.Run(ctx, migrate.Options{
			Owner: "mail", Roles: []string{"worker"}, River: jobsmigrate.River{},
			Dir: v7Dir, Config: c.Config("mail_migrator"),
		})
		check(t, err)
		if applied != 7 {
			t.Fatalf("seeded v7 applied=%d, want 7", applied)
		}

		admin := connect(t, c.AdminDSN("mail"))
		workerPool := openPool(t, c, "mail_worker")
		workerConn := connect(t, c.DSN("mail_worker"))

		pendingID := enqueueEventMail(t, ctx, workerPool, "upgrade-pending", time.Now().UTC().Add(time.Hour))
		retryID := enqueueEventMail(t, ctx, workerPool, "upgrade-retry", time.Now().UTC().Add(time.Hour))
		uncertainID := enqueueEventMail(t, ctx, workerPool, "upgrade-uncertain", time.Now().UTC().Add(time.Hour))
		acceptedID := enqueueEventMail(t, ctx, workerPool, "upgrade-accepted", time.Now().UTC().Add(time.Hour))
		reconID := enqueueEventMail(t, ctx, workerPool, "upgrade-recon", time.Now().UTC().Add(time.Hour))

		_, err = workerConn.Exec(ctx, `UPDATE app.mail_deliveries
			SET status = 'accepted', attempt_count = 2,
				first_attempted_at = now() - interval '2 hours',
				last_attempted_at = now() - interval '1 hour',
				uncertain_since = now() - interval '2 hours',
				provider_name = 'resend', provider_message_id = 'prior-msg',
				provider_replayed = true, accepted_at = now() - interval '1 hour',
				finalized_at = now() - interval '1 hour'
			WHERE delivery_id = $1`, acceptedID)
		check(t, err)
		_, err = workerConn.Exec(ctx, `UPDATE app.mail_deliveries
			SET status = 'needs_reconciliation', attempt_count = 1,
				first_attempted_at = now() - interval '25 hours',
				last_attempted_at = now() - interval '25 hours',
				uncertain_since = now() - interval '25 hours',
				last_error_code = 'mail_reconciliation_required',
				finalized_at = now() - interval '2 hours'
			WHERE delivery_id = $1`, reconID)
		check(t, err)
		_, err = admin.Exec(ctx, `UPDATE app.river_job
			SET state = 'completed', finalized_at = now()
			WHERE args->>'delivery_id' = $1`, acceptedID)
		check(t, err)
		_, err = admin.Exec(ctx, `UPDATE app.river_job
			SET state = 'cancelled', finalized_at = now()
			WHERE args->>'delivery_id' = $1`, reconID)
		check(t, err)

		v8Dir := copyMigrationsUpTo(t, filepath.Join(eventMailRoot, "migrations"), 8)
		applied, err = migrate.Run(ctx, migrate.Options{
			Owner: "mail", Roles: []string{"worker"}, River: jobsmigrate.River{},
			Dir: v8Dir, Config: c.Config("mail_migrator"),
		})
		check(t, err)
		if applied != 1 {
			t.Fatalf("staged v8 applied=%d, want 1", applied)
		}
		assert(t, admin, `SELECT NOT convalidated FROM pg_catalog.pg_constraint
			WHERE conrelid = 'app.mail_deliveries'::regclass AND conname = 'mail_pending_invariant'`)

		v8VerifyPath := filepath.Join(t.TempDir(), "verify.sql")
		write(t, v8VerifyPath, "SELECT true;\n")
		if _, err := migrate.Run(ctx, migrate.Options{
			Owner:      "mail",
			Roles:      []string{"worker"},
			River:      jobsmigrate.River{},
			Dir:        v8Dir,
			VerifyFile: v8VerifyPath,
			Config:     c.Config("mail_migrator"),
		}); !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("migrator passed while mail_pending_invariant was NOT VALID at v8: got %v, want ErrPostconditions", err)
		}

		concurrentTx, err := workerConn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		check(t, err)
		defer func() { _ = concurrentTx.Rollback(context.Background()) }()
		concurrentID := uuid.Must(uuid.NewV7())
		_, err = concurrentTx.Exec(ctx, `INSERT INTO app.mail_deliveries
			(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
			VALUES ($1, 'concurrent-during-validate', 'invitation', $2, 'invitation', 1, now() + interval '1 hour')`,
			concurrentID, uuid.Must(uuid.NewV7()))
		check(t, err)

		totalMigrations := countMigrations(t, filepath.Join(eventMailRoot, "migrations"))
		migration(t, c.Migration(t, eventMailRoot, "mail"), "applied="+strconv.Itoa(totalMigrations-8))
		check(t, concurrentTx.Commit(ctx))
		migration(t, c.Migration(t, eventMailRoot, "mail"), "applied=0")

		verifySQL := string(read(t, filepath.Join(eventMailRoot, "verify.sql")))
		assert(t, admin, verifySQL)
		verifyOpts := migrate.Options{
			Owner:      "mail",
			Roles:      []string{"worker"},
			River:      jobsmigrate.River{},
			Dir:        filepath.Join(eventMailRoot, "migrations"),
			VerifyFile: filepath.Join(eventMailRoot, "verify.sql"),
			Config:     c.Config("mail_migrator"),
		}
		for _, mutate := range [][]string{
			{"ALTER TABLE app.mail_deliveries DROP CONSTRAINT mail_pending_invariant"},
			{
				"ALTER TABLE app.mail_deliveries DROP CONSTRAINT mail_pending_invariant",
				`ALTER TABLE app.mail_deliveries ADD CONSTRAINT mail_pending_invariant
					CHECK (status <> 'pending' OR (attempt_count = 0 AND uncertain_since IS NULL)) NOT VALID`,
			},
			{
				"ALTER TABLE app.mail_deliveries DROP CONSTRAINT mail_pending_invariant",
				`ALTER TABLE app.mail_deliveries ADD CONSTRAINT mail_pending_invariant
					CHECK (status <> 'pending' OR attempt_count = 0)`,
			},
		} {
			for _, stmt := range mutate {
				_, err = admin.Exec(ctx, stmt)
				check(t, err)
			}
			_, err = migrate.Run(ctx, verifyOpts)
			if !errors.Is(err, migrate.ErrPostconditions) {
				t.Fatalf("migrator verification passed after mutation %v: got err=%v, want ErrPostconditions", mutate, err)
			}
			_, err = admin.Exec(ctx, `ALTER TABLE app.mail_deliveries DROP CONSTRAINT IF EXISTS mail_pending_invariant`)
			check(t, err)
			_, err = admin.Exec(ctx, `ALTER TABLE app.mail_deliveries ADD CONSTRAINT mail_pending_invariant
				CHECK (status <> 'pending' OR (attempt_count = 0 AND uncertain_since IS NULL))`)
			check(t, err)
			reapplied, err := migrate.Run(ctx, verifyOpts)
			check(t, err)
			if reapplied != 0 {
				t.Fatalf("expected idempotent rerun after restore, got applied=%d", reapplied)
			}
		}

		check(t, mailworker.CheckAccess(ctx, workerPool))
		check(t, mailrecover.CheckAccess(ctx, workerPool))
		assert(t, workerConn, "SELECT "+mailenqueue.AccessSQL)

		mailSrv := mailtest.Start(t)
		mailSrv.QueueFor(retryID, mailtest.Action{Status: 429})
		mailSrv.QueueFor(uncertainID, mailtest.Action{DropAfterAccept: true})
		client, err := resend.New(mailSrv.Config("Invitations <no-reply@example.test>"))
		check(t, err)

		runMailWorkerUntil(t, ctx, admin, workerPool, client, `SELECT count(*) = 3
			FROM app.river_job WHERE kind = 'mail_send_v1' AND queue = 'mail'
				AND args->>'delivery_id' IN ($1, $2, $3) AND state = 'completed'`,
			pendingID, retryID, uncertainID)

		assertSQL(t, ctx, admin, `SELECT status = 'accepted' AND attempt_count = 1
			FROM app.mail_deliveries WHERE delivery_id = $1`, pendingID)
		assertSQL(t, ctx, admin, `SELECT d.status = 'accepted' AND d.attempt_count = 2 AND d.uncertain_since IS NULL
			AND j.attempt = 2 AND j.errors[1]->>'error' = 'mail_rate_limited'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.id = d.river_job_id
			WHERE d.delivery_id = $1`, retryID)
		assertSQL(t, ctx, admin, `SELECT d.status = 'accepted' AND d.attempt_count = 2 AND d.uncertain_since IS NOT NULL
			AND d.provider_replayed IS TRUE AND j.attempt = 2 AND j.errors[1]->>'error' = 'mail_unconfirmed'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.id = d.river_job_id
			WHERE d.delivery_id = $1`, uncertainID)

		assertSQL(t, ctx, admin, `SELECT (SELECT status = 'accepted' AND attempt_count = 2 FROM app.mail_deliveries WHERE delivery_id = $1)
			AND (SELECT status = 'needs_reconciliation' AND attempt_count = 1 FROM app.mail_deliveries WHERE delivery_id = $2)`,
			acceptedID, reconID)
	})

	t.Run("contradictory_rows_refusal_resolution_and_release_resume", func(t *testing.T) {
		c := pgtest.Start(t)
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()

		c.Prepare(t, "mail", "worker")
		v7Dir := copyMigrationsUpTo(t, filepath.Join(eventMailRoot, "migrations"), 7)
		applied, err := migrate.Run(ctx, migrate.Options{
			Owner: "mail", Roles: []string{"worker"}, River: jobsmigrate.River{},
			Dir: v7Dir, Config: c.Config("mail_migrator"),
		})
		check(t, err)
		if applied != 7 {
			t.Fatalf("seeded v7 applied=%d, want 7", applied)
		}

		admin := connect(t, c.AdminDSN("mail"))
		workerPool := openPool(t, c, "mail_worker")
		workerConn := connect(t, c.DSN("mail_worker"))

		sendBy := time.Now().UTC().Add(2 * time.Hour)
		validID := enqueueEventMail(t, ctx, workerPool, "clean-pending", sendBy)
		retryableID := enqueueEventMail(t, ctx, workerPool, "live-retryable", sendBy)
		badAttemptID := enqueueEventMail(t, ctx, workerPool, "bad-attempt-pending", sendBy)
		badUncertainID := enqueueEventMail(t, ctx, workerPool, "bad-uncertain-pending", sendBy)

		_, err = workerConn.Exec(ctx, `UPDATE app.mail_deliveries
			SET status = 'retryable',
				attempt_count = 1,
				first_attempted_at = now() - interval '5 minutes',
				last_attempted_at = now() - interval '5 minutes',
				last_error_code = 'mail_unavailable'
			WHERE delivery_id = $1`, retryableID)
		check(t, err)
		_, err = admin.Exec(ctx, `UPDATE app.river_job
			SET state = 'retryable',
				attempt = 1,
				scheduled_at = now() + interval '1 hour'
			WHERE args->>'delivery_id' = $1`, retryableID)
		check(t, err)

		firstAttempted := time.Now().UTC().Add(-30 * time.Minute).Truncate(time.Microsecond)
		lastAttempted := time.Now().UTC().Add(-10 * time.Minute).Truncate(time.Microsecond)
		uncertainAt := time.Now().UTC().Add(-20 * time.Minute).Truncate(time.Microsecond)
		savedHash := bytes.Repeat([]byte{0xcd}, 32)

		_, err = workerConn.Exec(ctx, `UPDATE app.mail_deliveries
			SET attempt_count = 2,
				first_attempted_at = $2,
				last_attempted_at = $3,
				last_error_code = 'mail_unavailable',
				river_job_id = 999999
			WHERE delivery_id = $1`, badAttemptID, firstAttempted, lastAttempted)
		check(t, err)
		_, err = workerConn.Exec(ctx, `UPDATE app.mail_deliveries
			SET uncertain_since = $2,
				dedupe_scope = 'resend|https://mail.example.test|acct-1',
				request_sha256 = $3
			WHERE delivery_id = $1`, badUncertainID, uncertainAt, savedHash)
		check(t, err)
		_, err = admin.Exec(ctx, `UPDATE app.river_job
			SET state = 'discarded',
				attempt = 1,
				max_attempts = 1,
				finalized_at = now() - interval '15 minutes'
			WHERE args->>'delivery_id' = $1`, badUncertainID)
		check(t, err)

		assertSQL(t, ctx, workerConn, `SELECT NOT EXISTS (
			SELECT FROM app.river_job WHERE queue = 'mail' AND state = 'running'
		) AND EXISTS (
			SELECT FROM app.river_job WHERE args->>'delivery_id' = $1 AND state = 'available' AND attempt = 0
		)`, badAttemptID)
		if found := scanContradictoryPending(t, ctx, workerConn); len(found) != 2 {
			t.Fatalf("pre-upgrade scan found %d contradictions, want 2", len(found))
		}

		totalMigrations := countMigrations(t, filepath.Join(eventMailRoot, "migrations"))
		releaseDir := t.TempDir()
		runRelease := eventMailReleaseBundle(t, c, releaseDir)
		migration(t, runRelease(), "migration_failed")

		assertSQL(t, ctx, admin, `SELECT (SELECT max(version_id) = 8 FROM migrations.goose_db_version)
			AND (SELECT count(*) = $1 FROM migrations.release_file)
			AND EXISTS (SELECT FROM pg_catalog.pg_constraint
				WHERE conrelid = 'app.mail_deliveries'::regclass
					AND conname = 'mail_pending_invariant'
					AND NOT convalidated)`, totalMigrations)

		migrator := connect(t, c.DSN("mail_migrator"))
		_, err = migrator.Exec(ctx, `ALTER TABLE app.mail_deliveries VALIDATE CONSTRAINT mail_pending_invariant`)
		requirePendingConstraintViolation(t, ctx, migrator, "validate_existing_rows", false, err)

		_, err = workerConn.Exec(ctx, `UPDATE app.mail_deliveries SET attempt_count = 1 WHERE delivery_id = $1`, validID)
		requirePendingConstraintViolation(t, ctx, workerConn, "not_valid_blocks_new_attempt_count", false, err)
		_, err = workerConn.Exec(ctx, `UPDATE app.mail_deliveries SET uncertain_since = now() WHERE delivery_id = $1`, validID)
		requirePendingConstraintViolation(t, ctx, workerConn, "not_valid_blocks_new_uncertain_since", false, err)

		assertSQL(t, ctx, workerConn, `SELECT status = 'pending' AND attempt_count = 2 AND last_error_code = 'mail_unavailable'
			FROM app.mail_deliveries WHERE delivery_id = $1`, badAttemptID)
		assertSQL(t, ctx, workerConn, `SELECT status = 'pending' AND attempt_count = 0 AND uncertain_since = $2
			AND dedupe_scope = 'resend|https://mail.example.test|acct-1' AND request_sha256 = $3
			FROM app.mail_deliveries WHERE delivery_id = $1`, badUncertainID, uncertainAt, savedHash)

		_, err = admin.Exec(ctx, `UPDATE app.river_job
			SET state = 'running', attempt = 1, attempted_at = now()
			WHERE args->>'delivery_id' = $1`, badAttemptID)
		check(t, err)

		detectedWhileRunning := scanContradictoryPending(t, ctx, workerConn)
		if len(detectedWhileRunning) != 2 {
			t.Fatalf("detected %d contradictory rows while running, want 2", len(detectedWhileRunning))
		}
		var sawRunning bool
		for _, row := range detectedWhileRunning {
			if row.matchedJobID == nil || row.recoveryDecisions != 0 {
				t.Fatalf("unexpected detected row metadata: %+v", row)
			}
			switch row.deliveryID {
			case badAttemptID:
				if row.attemptCount != 2 || row.uncertainSince != nil || row.runningJobs != 1 {
					t.Fatalf("badAttempt detection mismatch while running: %+v", row)
				}
				sawRunning = true
			case badUncertainID:
				if row.attemptCount != 0 || row.uncertainSince == nil || !row.uncertainSince.Equal(uncertainAt) || row.runningJobs != 0 {
					t.Fatalf("badUncertain detection mismatch: %+v", row)
				}
			default:
				t.Fatalf("unexpected delivery in detection output: %+v", row)
			}
		}
		if !sawRunning {
			t.Fatal("detection query missed running job behind stale river_job_id")
		}

		quarantinePendingRow(t, ctx, workerPool, badAttemptID)
		assertSQL(t, ctx, admin, `SELECT d.status = 'pending' AND d.attempt_count = 2 AND j.state = 'running'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id' = d.delivery_id::text
			WHERE d.delivery_id = $1`, badAttemptID)

		quarantinePendingRow(t, ctx, workerPool, retryableID)
		assertSQL(t, ctx, admin, `SELECT d.status = 'retryable' AND d.attempt_count = 1 AND j.state = 'retryable'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id' = d.delivery_id::text
			WHERE d.delivery_id = $1`, retryableID)

		_, err = admin.Exec(ctx, `UPDATE app.river_job
			SET state = 'available', attempt = 0, attempted_at = NULL
			WHERE args->>'delivery_id' = $1`, badAttemptID)
		check(t, err)

		for _, id := range []string{badAttemptID, badUncertainID} {
			quarantinePendingRow(t, ctx, workerPool, id)
		}
		if remaining := scanContradictoryPending(t, ctx, workerConn); len(remaining) != 0 {
			t.Fatalf("expected 0 contradictory rows after quarantine, got %+v", remaining)
		}

		assertSQL(t, ctx, admin, `SELECT d.status = 'needs_reconciliation' AND d.attempt_count = 2
			AND d.first_attempted_at = $2 AND d.last_attempted_at = $3
			AND d.uncertain_since = $3 AND d.last_error_code = 'mail_unavailable' AND d.finalized_at IS NOT NULL
			AND j.state = 'cancelled' AND j.attempt = 0
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id' = d.delivery_id::text
			WHERE d.delivery_id = $1`, badAttemptID, firstAttempted, lastAttempted)
		assertSQL(t, ctx, admin, `SELECT d.status = 'needs_reconciliation' AND d.attempt_count = 0
			AND d.uncertain_since = $2 AND d.last_error_code = 'mail_reconciliation_required'
			AND d.dedupe_scope = 'resend|https://mail.example.test|acct-1' AND d.request_sha256 = $3
			AND d.finalized_at IS NOT NULL AND j.state = 'discarded'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id' = d.delivery_id::text
			WHERE d.delivery_id = $1`, badUncertainID, uncertainAt, savedHash)

		originalManifest := read(t, filepath.Join(releaseDir, "manifest.json"))
		tamperedManifest := append(slices.Clone(originalManifest), '\n')
		write(t, filepath.Join(releaseDir, "manifest.json"), string(tamperedManifest))
		wrongRelease := runRelease()
		wrongRelease.Args[len(wrongRelease.Args)-1] = hash(tamperedManifest)
		migration(t, wrongRelease, "migration_history")
		write(t, filepath.Join(releaseDir, "manifest.json"), string(originalManifest))

		migration(t, runRelease(), "applied="+strconv.Itoa(totalMigrations-8))
		migration(t, runRelease(), "applied=0")
		assert(t, admin, string(read(t, filepath.Join(eventMailRoot, "verify.sql"))))
		if remaining := scanContradictoryPending(t, ctx, workerConn); len(remaining) != 0 {
			t.Fatalf("found contradictions before restart: %+v", remaining)
		}
		assertSQL(t, ctx, workerConn, `SELECT NOT EXISTS (
			SELECT FROM app.river_job
			WHERE queue = 'mail' AND kind = 'mail_send_v1' AND args->>'delivery_id' IN ($1, $2)
				AND state IN ('available', 'scheduled', 'retryable', 'pending', 'running')
		)`, badAttemptID, badUncertainID)

		mailSrv := mailtest.Start(t)
		client, err := resend.New(mailSrv.Config("Invitations <no-reply@example.test>"))
		check(t, err)
		runMailWorkerUntil(t, ctx, admin, workerPool, client, `SELECT d.status = 'accepted' AND d.attempt_count = 1
			AND j.state = 'completed' FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id' = d.delivery_id::text
			WHERE d.delivery_id = $1`, validID)
		if mailSrv.Calls() != 1 {
			t.Fatalf("expected only clean pending delivery to send, got %d provider calls", mailSrv.Calls())
		}

		badAttemptReport, err := mailrecover.Inspect(ctx, workerPool, badAttemptID, mailrecover.Handler{})
		check(t, err)
		if badAttemptReport.Status != "needs_reconciliation" || badAttemptReport.AttemptCount != 2 ||
			!badAttemptReport.HadUncertain || badAttemptReport.Closed || badAttemptReport.JobState != "cancelled" {
			t.Fatalf("unexpected inspect report for quarantined attempt row: %+v", badAttemptReport)
		}
		confirmed, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID:                 uuid.Must(uuid.NewV7()).String(),
			DeliveryID:         badAttemptID,
			Action:             mailrecover.ActionConfirmAccepted,
			Actor:              "ops-mail",
			Reason:             "provider audit log confirmed prior acceptance",
			EvidenceRef:        "provider-log-42",
			ExpectedStatus:     badAttemptReport.Status,
			ExpectedAttempt:    badAttemptReport.AttemptCount,
			ExpectedJobState:   badAttemptReport.JobState,
			ExpectedJobAttempt: badAttemptReport.JobAttempt,
			ProviderName:       "resend",
			ProviderMessageID:  "provider-msg-42",
		}, mailrecover.Handler{})
		check(t, err)
		if confirmed.Status != "accepted" || confirmed.AttemptCount != 2 ||
			confirmed.UncertainSince == nil || !confirmed.UncertainSince.Equal(lastAttempted) {
			t.Fatalf("unexpected confirm_accepted outcome: %+v", confirmed)
		}

		badUncertainReport, err := mailrecover.Inspect(ctx, workerPool, badUncertainID, mailrecover.Handler{})
		check(t, err)
		if badUncertainReport.Status != "needs_reconciliation" || badUncertainReport.AttemptCount != 0 ||
			!badUncertainReport.HadUncertain || badUncertainReport.UncertainSince == nil ||
			!badUncertainReport.UncertainSince.Equal(uncertainAt) || badUncertainReport.JobState != "discarded" {
			t.Fatalf("unexpected inspect report for quarantined uncertain row: %+v", badUncertainReport)
		}
		if _, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID:                 uuid.Must(uuid.NewV7()).String(),
			DeliveryID:         badUncertainID,
			Action:             mailrecover.ActionConfirmAccepted,
			Actor:              "ops-mail",
			Reason:             "confirm_accepted requires positive attempt count",
			EvidenceRef:        "provider-log-43",
			ExpectedStatus:     badUncertainReport.Status,
			ExpectedAttempt:    badUncertainReport.AttemptCount,
			ExpectedJobState:   badUncertainReport.JobState,
			ExpectedJobAttempt: badUncertainReport.JobAttempt,
			ProviderName:       "resend",
			ProviderMessageID:  "provider-msg-43",
		}, mailrecover.Handler{}); !errors.Is(err, mailrecover.ErrDenied) {
			t.Fatalf("confirm_accepted with attempt_count=0 got err=%v, want mailrecover.ErrDenied", err)
		}
		disposed, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID:                 uuid.Must(uuid.NewV7()).String(),
			DeliveryID:         badUncertainID,
			Action:             mailrecover.ActionDispose,
			Actor:              "ops-mail",
			Reason:             "confirmed non-delivery from provider logs",
			DependentOutcome:   "no resend requested",
			ExpectedStatus:     badUncertainReport.Status,
			ExpectedAttempt:    badUncertainReport.AttemptCount,
			ExpectedJobState:   badUncertainReport.JobState,
			ExpectedJobAttempt: badUncertainReport.JobAttempt,
		}, mailrecover.Handler{})
		check(t, err)
		if !disposed.Closed || disposed.AttemptCount != 0 || disposed.Status != "needs_reconciliation" ||
			disposed.UncertainSince == nil || !disposed.UncertainSince.Equal(uncertainAt) {
			t.Fatalf("unexpected dispose outcome: %+v", disposed)
		}
	})
}
