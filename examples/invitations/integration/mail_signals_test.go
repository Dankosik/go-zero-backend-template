//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/examples/invitations/jobs/producer"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/tests/fixtures/pgtest"
)

type mailBacklogRow struct {
	DeliveryID    string
	SourceKind    string
	Status        string
	AttemptCount  int64
	LastErrorCode *string
	JobState      *string
	MatchedJobID  *int64
}

type jobAttemptKey struct {
	queue     string
	kind      string
	outcome   string
	exhausted string
}

func queryMailBacklogRO(t *testing.T, ctx context.Context, roConn *pgx.Conn, mandatoryKinds string) []mailBacklogRow {
	t.Helper()
	var out []mailBacklogRow
	check(t, pgx.BeginTxFunc(ctx, roConn, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if mandatoryKinds != "" {
			if _, err := tx.Exec(ctx, "SELECT set_config('app.mandatory_mail_source_kinds', $1, true)", mandatoryKinds); err != nil {
				return err
			}
		}
		rows, err := tx.Query(ctx, `SELECT delivery_id, source_kind, status, attempt_count,
			last_error_code, job_state, matched_job_id FROM diagnostics.mail_backlog`)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(rows, pgx.RowToStructByPos[mailBacklogRow])
		return err
	}))
	return out
}

func collectJobAttempts(t *testing.T, reader *sdkmetric.ManualReader) map[jobAttemptKey]int64 {
	t.Helper()
	counts := map[jobAttemptKey]int64{}
	for _, dp := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "jobs_attempts_total") {
		queue, _ := dp.Attributes.Value("job.queue")
		kind, _ := dp.Attributes.Value("job.kind")
		outcome, _ := dp.Attributes.Value("job.outcome")
		var exhausted string
		if v, ok := dp.Attributes.Value("job.exhausted"); ok {
			exhausted = v.String()
		}
		counts[jobAttemptKey{
			queue:     queue.AsString(),
			kind:      kind.AsString(),
			outcome:   outcome.AsString(),
			exhausted: exhausted,
		}] += dp.Value
	}
	return counts
}

func TestInvitationMailDiagnosticSignalsAndRecovery(t *testing.T) {
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	reader := oteltest.RecordMetrics(t)
	admin := connectConn(t, cluster.AdminDSN("invitations"))

	roConn := pgtest.DiagnosticReader(t, admin, "mail_backlog.sql", "river_backlog.sql", "request_receipt_by_op_ref.sql")
	for _, stmt := range []string{
		"SELECT email FROM app.invitations",
		"SELECT provider_message_id FROM app.mail_deliveries",
		"SELECT principal_id FROM app.request_receipt",
		"SELECT idempotency_key FROM app.request_receipt",
		"SELECT response FROM app.request_receipt",
		"SELECT args FROM app.river_job",
		"SELECT errors FROM app.river_job",
		"SELECT metadata FROM app.river_job",
		"UPDATE app.mail_deliveries SET status = 'cancelled'",
	} {
		_, err := roConn.Exec(ctx, stmt)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != pgerrcode.InsufficientPrivilege {
			t.Fatalf("diagnostic access to %q = %v, want 42501", stmt, err)
		}
	}

	appPool := openPool(t, "invitations", cluster.Config("invitations_app"))
	workerPool := openWorkerPool(t, "invitations", cluster.Config("invitations_worker"))

	enqueueMail := openProducer(t, appPool, producer.Attach)
	mailSrv := startResendStub(t)
	workerClient := newResendClient(t, mailSrv.config("Invitations <no-reply@example.test>"))

	mailWorker := resendworker.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}

	createInvitation := func(tb *testing.T, recipient string) (string, string) {
		tb.Helper()
		invID := uuid.New().String()
		return invID, createInvitationWithMail(tb, ctx, appPool, admin, enqueueMail, invID, recipient)
	}

	runWorkerUntil := func(tb *testing.T, cond string, args ...any) {
		tb.Helper()
		done, errFn, stopRun := startBackground(tb, ctx, func(runCtx context.Context) error {
			return mailWorker.Run(runCtx, workerPool, workerClient, 2, 2*time.Second)
		})
		awaitSQLOrDone(tb, ctx, admin, done, errFn, 15*time.Second, 25*time.Millisecond, cond, args...)
		check(tb, stopRun())
	}

	t.Run("normal_completed_delivery_has_zero_backlog_and_op_ref_receipt", func(t *testing.T) {
		scope := idempotency.Scope{
			TenantID:    uuid.New().String(),
			PrincipalID: uuid.New().String(),
			Operation:   "invitations.create",
			Key:         uuid.New().String(),
		}
		_, err := admin.Exec(ctx, `INSERT INTO app.request_receipt
			(tenant_id, principal_id, operation, idempotency_key, comparison_version, intent, response_version, http_status, response)
			VALUES ($1, $2, $3, $4, 1, '{}'::jsonb, 1, 201, '{}'::jsonb)`,
			scope.TenantID, scope.PrincipalID, scope.Operation, scope.Key)
		check(t, err)

		_, delID := createInvitation(t, "normal-signal@example.test")
		expect(t, roConn, `SELECT status='pending' AND river_job_id IS NULL AND matched_job_id IS NOT NULL
			AND job_state='available' FROM diagnostics.mail_backlog WHERE delivery_id=$1`, delID)
		expect(t, roConn, `SELECT oldest_due IS NOT NULL AND job_count=1 FROM diagnostics.river_backlog
			WHERE queue='mail' AND job_state='available'`)
		runWorkerUntil(t, "SELECT status = 'sent' FROM app.mail_deliveries WHERE delivery_id = $1", delID)

		if rows := queryMailBacklogRO(t, ctx, roConn, "invitation"); len(rows) != 0 {
			t.Fatalf("expected 0 backlog rows for completed delivery, got %+v", rows)
		}

		expect(t, roConn, "SELECT NOT EXISTS (SELECT FROM diagnostics.request_receipt_by_op_ref)")
		tx, err := roConn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		check(t, err)
		defer func() {
			cleanCtx, cleanCancel := cleanupCtx(t)
			defer cleanCancel()
			_ = postgres.Rollback(cleanCtx, tx)
		}()
		_, err = tx.Exec(ctx, "SELECT set_config('app.op_ref', $1, true)", scope.Ref())
		check(t, err)
		var operation string
		var compVer, respVer, httpStatus int64
		var acceptedAt time.Time
		check(t, tx.QueryRow(ctx, "SELECT * FROM diagnostics.request_receipt_by_op_ref").Scan(&operation, &compVer, &respVer, &httpStatus, &acceptedAt))
		check(t, tx.Commit(ctx))
		if operation != "invitations.create" || httpStatus != 201 {
			t.Fatalf("unexpected op_ref receipt lookup: op=%q status=%d", operation, httpStatus)
		}

		var leaderPresent bool
		var leaderExpires *time.Time
		check(t, roConn.QueryRow(ctx, "SELECT * FROM diagnostics.river_leader").Scan(&leaderPresent, &leaderExpires))
		if leaderPresent || leaderExpires != nil {
			t.Fatalf("expected no active river leader after clean stop, got present=%t expires=%v", leaderPresent, leaderExpires)
		}
		expect(t, roConn, `SELECT NOT EXISTS (SELECT FROM diagnostics.river_backlog)
			AND NOT EXISTS (SELECT FROM diagnostics.river_jobs)`)
		counts := collectJobAttempts(t, reader)
		wantKey := jobAttemptKey{queue: "mail", kind: "mail_send_v1", outcome: "success", exhausted: "false"}
		if counts[wantKey] < 1 {
			t.Fatalf("expected successful mail job attempt metric, got %v", counts)
		}
	})

	t.Run("expired_mandatory_notice_caught_by_sql", func(t *testing.T) {
		_, delID := createInvitation(t, "expired-mandatory@example.test")
		_, err := admin.Exec(ctx, "UPDATE app.mail_deliveries SET send_by = now() - interval '1 minute' WHERE delivery_id = $1", delID)
		check(t, err)

		callsBefore := mailSrv.callsTotal()
		runWorkerUntil(t, "SELECT status = 'cancelled' AND last_error_code = 'expired' FROM app.mail_deliveries WHERE delivery_id = $1", delID)
		if mailSrv.callsTotal() != callsBefore {
			t.Fatalf("expired delivery should make 0 provider POSTs, got %d", mailSrv.callsTotal()-callsBefore)
		}

		if rows := queryMailBacklogRO(t, ctx, roConn, ""); len(rows) != 0 {
			t.Fatalf("expected optional backlog query to ignore expired notice without mandatory filter, got %+v", rows)
		}
		backlog := queryMailBacklogRO(t, ctx, roConn, "invitation")
		if len(backlog) != 1 || backlog[0].DeliveryID != delID || backlog[0].Status != "cancelled" ||
			backlog[0].LastErrorCode == nil || *backlog[0].LastErrorCode != "expired" ||
			backlog[0].JobState == nil || *backlog[0].JobState != "completed" {
			t.Fatalf("expected mandatory expired notice in backlog SQL, got %+v", backlog)
		}
		_, err = admin.Exec(ctx, "DELETE FROM app.mail_deliveries WHERE delivery_id = $1", delID)
		check(t, err)
	})

	t.Run("exhausted_429_triggers_metric_and_backlog", func(t *testing.T) {
		_, delID := createInvitation(t, "exhausted-429@example.test")
		_, err := admin.Exec(ctx, `UPDATE app.river_job SET max_attempts = 2
			WHERE kind = 'mail_send_v1' AND queue = 'mail' AND args @> jsonb_build_object('delivery_id', $1::text)`, delID)
		check(t, err)
		throttle := stubMailAction{status: 429, errorName: "rate_limit_exceeded", retryAfter: "60"}
		mailSrv.queue(delID, throttle, throttle)

		const settled = `SELECT EXISTS(
			SELECT FROM app.river_job j JOIN app.mail_deliveries d ON d.river_job_id = j.id
			WHERE d.delivery_id = $1 AND d.attempt_count = $2 AND j.state <> 'running'
		)`
		runWorkerUntil(t, settled, delID, 1)
		expect(t, admin, `SELECT state='retryable' AND attempt=1 AND scheduled_at >= attempted_at + interval '60 seconds'
			FROM app.river_job WHERE args->>'delivery_id'=$1`, delID)
		_, err = admin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1`, delID)
		check(t, err)
		runWorkerUntil(t, settled, delID, 2)
		if got := mailSrv.callsFor(delID); got != 2 {
			t.Fatalf("throttled requests = %d, want 2", got)
		}

		counts := collectJobAttempts(t, reader)
		wantExhausted := jobAttemptKey{queue: "mail", kind: "mail_send_v1", outcome: "failed", exhausted: "true"}
		if counts[wantExhausted] < 1 {
			t.Fatalf("expected exhausted mail job metric, got %v", counts)
		}
		backlog := queryMailBacklogRO(t, ctx, roConn, "invitation")
		if len(backlog) != 1 || backlog[0].DeliveryID != delID || backlog[0].Status != "pending" || backlog[0].AttemptCount != 2 ||
			backlog[0].LastErrorCode == nil || *backlog[0].LastErrorCode != "mail_rate_limited" ||
			backlog[0].JobState == nil || *backlog[0].JobState != "discarded" ||
			backlog[0].MatchedJobID == nil {
			t.Fatalf("unexpected exhausted 429 backlog row: %+v", backlog)
		}
		expect(t, roConn, `SELECT queue = 'mail' AND kind = 'mail_send_v1'
			AND job_state = 'discarded' AND attempt = max_attempts FROM diagnostics.river_jobs
			WHERE job_id = $1`, *backlog[0].MatchedJobID)
		expect(t, roConn, `SELECT oldest_due IS NULL FROM diagnostics.river_backlog
			WHERE queue='mail' AND kind='mail_send_v1' AND job_state='discarded'`)
	})
}
