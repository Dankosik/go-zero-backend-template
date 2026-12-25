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
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/examples/invitations/jobs/producer"
	"example.com/backend/internal/platform/idempotency"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/recover/resendcmd"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/pgtest"
)

type mailBacklogRow struct {
	deliveryID         string
	sourceKind         string
	status             string
	cancelReason       *string
	hadUncertain       bool
	effectiveUncertain *time.Time
	uncertainSince     *time.Time
	jobState           *string
	matchedJobID       *int64
}

func queryMailBacklogRO(t *testing.T, ctx context.Context, roConn *pgx.Conn, mandatoryKinds string) []mailBacklogRow {
	t.Helper()
	tx, err := roConn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	check(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	if mandatoryKinds != "" {
		_, err = tx.Exec(ctx, "SELECT set_config('app.mandatory_mail_source_kinds', $1, true)", mandatoryKinds)
		check(t, err)
	}
	rows, err := tx.Query(ctx, `SELECT delivery_id, source_kind, status, cancel_reason, had_uncertain,
		effective_uncertain, uncertain_since, job_state, matched_job_id FROM diagnostics.mail_backlog`)
	check(t, err)
	defer rows.Close()
	var out []mailBacklogRow
	for rows.Next() {
		var row mailBacklogRow
		check(t, rows.Scan(&row.deliveryID, &row.sourceKind, &row.status, &row.cancelReason, &row.hadUncertain,
			&row.effectiveUncertain, &row.uncertainSince, &row.jobState, &row.matchedJobID))
		out = append(out, row)
	}
	check(t, rows.Err())
	check(t, tx.Commit(ctx))
	return out
}

func collectJobAttempts(t *testing.T, ctx context.Context, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	check(t, reader.Collect(ctx, &rm))
	counts := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "jobs_attempts_total" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				var queue, kind, outcome, exhausted string
				for _, attr := range dp.Attributes.ToSlice() {
					switch attr.Key {
					case "job.queue":
						queue = attr.Value.AsString()
					case "job.kind":
						kind = attr.Value.AsString()
					case "job.outcome":
						outcome = attr.Value.AsString()
					case "job.exhausted":
						exhausted = attr.Value.String()
					}
				}
				counts[queue+"|"+kind+"|"+outcome+"|"+exhausted] += dp.Value
			}
		}
	}
	return counts
}

func TestInvitationMailDiagnosticSignalsAndRecovery(t *testing.T) {
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		_ = mp.Shutdown(context.Background())
	})

	admin, err := pgx.Connect(ctx, cluster.AdminDSN("invitations"))
	check(t, err)
	defer admin.Close(t.Context())

	roConn := pgtest.DiagnosticReader(t, admin, "mail_backlog.sql", "river_backlog.sql", "request_receipt_by_op_ref.sql")
	for _, stmt := range []string{
		"SELECT email FROM app.invitations",
		"SELECT principal_id FROM app.request_receipt",
		"SELECT idempotency_key FROM app.request_receipt",
		"SELECT response FROM app.request_receipt",
		"SELECT args FROM app.river_job",
		"SELECT errors FROM app.river_job",
		"SELECT metadata FROM app.river_job",
		"SELECT last_error_code FROM app.mail_deliveries",
		"SELECT actor FROM app.mail_delivery_recovery",
		"SELECT reason FROM app.mail_delivery_recovery",
		"SELECT evidence_ref FROM app.mail_delivery_recovery",
		"SELECT dependent_outcome FROM app.mail_delivery_recovery",
		"UPDATE app.mail_deliveries SET status = 'cancelled'",
	} {
		_, err := roConn.Exec(ctx, stmt)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != pgerrcode.InsufficientPrivilege {
			t.Fatalf("diagnostic access to %q = %v, want 42501", stmt, err)
		}
	}

	appPool, err := postgres.NewPool(ctx, "invitations", cluster.Config("invitations_app"))
	check(t, err)
	defer appPool.Close()
	workerPool, err := postgres.NewWorkerPool(ctx, "invitations", cluster.Config("invitations_worker"))
	check(t, err)
	defer workerPool.Close()

	enqueueMail, err := producer.New()
	check(t, err)
	mailSrv := mailtest.Start(t)
	workerClient, err := resend.New(mailSrv.Config("Invitations <no-reply@example.test>"))
	check(t, err)
	opClient, err := resend.New(mailSrv.OperatorConfig("Invitations <no-reply@example.test>"))
	check(t, err)

	mailWorker := resendworker.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}
	recoverHandler := mailrecover.Handler{
		Prepare:            prepare.Prepare,
		Transport:          workerClient,
		Verify:             resendcmd.NewVerifier(opClient),
		CheckAccess:        prepare.CheckSourceAccess,
		DispatchSettleWait: 100 * time.Millisecond,
	}

	createInvitation := func(tb *testing.T, email string) (string, string) {
		tb.Helper()
		invID := uuid.New().String()
		tx, err := appPool.Begin(ctx)
		check(tb, err)
		_, err = tx.Exec(ctx, `INSERT INTO app.invitations (id, team_id, created_by, email)
			VALUES ($1, gen_random_uuid(), gen_random_uuid(), $2)`, invID, email)
		if err == nil {
			err = enqueueMail(ctx, tx, invID)
		}
		if err != nil {
			_ = tx.Rollback(ctx)
			tb.Fatal(err)
		}
		check(tb, tx.Commit(ctx))
		var deliveryID string
		check(tb, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", invID).Scan(&deliveryID))
		return invID, deliveryID
	}

	runWorkerUntil := func(tb *testing.T, cond string, args ...any) {
		tb.Helper()
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- mailWorker.Run(runCtx, workerPool, workerClient, 2, 2*time.Second) }()
		defer func() {
			stop()
			check(tb, <-done)
		}()
		pgtest.AwaitSQL(tb, admin, 15*time.Second, 25*time.Millisecond, cond, args...)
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
		runWorkerUntil(t, "SELECT status = 'accepted' FROM app.mail_deliveries WHERE delivery_id = $1", delID)

		if rows := queryMailBacklogRO(t, ctx, roConn, "invitation"); len(rows) != 0 {
			t.Fatalf("expected 0 backlog rows for completed delivery, got %+v", rows)
		}

		expect(t, roConn, "SELECT NOT EXISTS (SELECT FROM diagnostics.request_receipt_by_op_ref)")
		tx, err := roConn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		check(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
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
		expect(t, roConn, `SELECT NOT EXISTS (SELECT FROM diagnostics.river_backlog)
			AND NOT EXISTS (SELECT FROM diagnostics.river_jobs)`)
		counts := collectJobAttempts(t, ctx, reader)
		if counts["mail|mail_send_v1|success|false"] < 1 {
			t.Fatalf("expected successful mail job attempt metric, got %v", counts)
		}
	})

	t.Run("dispatching_with_null_uncertain_since_detected_and_safely_confirmed", func(t *testing.T) {
		_, delID := createInvitation(t, "dispatching-null-uncertain@example.test")
		mailSrv.QueueFor(delID, mailtest.Action{DropAfterAccept: true})
		runWorkerUntil(t, "SELECT status = 'uncertain' FROM app.mail_deliveries WHERE delivery_id = $1", delID)

		stored, ok := mailSrv.ByKey(delID)
		if !ok || stored.ID == "" {
			t.Fatalf("provider did not record accepted email for %s", delID)
		}

		_, err := admin.Exec(ctx, `UPDATE app.mail_deliveries
			SET status = 'dispatching',
			    active_attempt_id = gen_random_uuid(),
			    last_error_code = 'private-legacy-provider-error',
			    uncertain_since = NULL,
			    last_attempted_at = now() - interval '30 seconds',
			    finalized_at = NULL
			WHERE delivery_id = $1`, delID)
		check(t, err)
		_, err = admin.Exec(ctx, `UPDATE app.river_job
			SET state = 'discarded', finalized_at = now(), metadata = '{"op_ref":"private-legacy-provider-error"}'
			WHERE id = (SELECT river_job_id FROM app.mail_deliveries WHERE delivery_id = $1)`, delID)
		check(t, err)
		expect(t, roConn, `SELECT to_jsonb(d)::text NOT LIKE '%private-legacy-provider-error%'
			AND to_jsonb(j)::text NOT LIKE '%private-legacy-provider-error%'
			FROM diagnostics.mail_backlog d JOIN diagnostics.river_jobs j ON j.job_id=d.matched_job_id
			WHERE d.delivery_id=$1`, delID)

		backlog := queryMailBacklogRO(t, ctx, roConn, "")
		if len(backlog) != 1 {
			t.Fatalf("expected 1 stranded dispatching backlog row, got %+v", backlog)
		}
		row := backlog[0]
		if row.deliveryID != delID || row.status != "dispatching" || !row.hadUncertain ||
			row.uncertainSince != nil || row.effectiveUncertain == nil {
			t.Fatalf("unexpected stranded dispatching row: %+v", row)
		}

		rep, err := mailrecover.Inspect(ctx, workerPool, delID, recoverHandler)
		check(t, err)
		if !rep.HadUncertain || rep.Status != "dispatching" || rep.UncertainSince != nil || rep.LastErrorCode != "mail_unknown" {
			t.Fatalf("unexpected mail-recover inspect report: %+v", rep)
		}

		callsBefore := mailSrv.Calls()
		_, retryErr := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID:                 uuid.New().String(),
			DeliveryID:         delID,
			Action:             mailrecover.ActionRetry,
			Actor:              "oncall-operator",
			Reason:             "Unsafe plain retry must be rejected",
			ExpectedStatus:     rep.Status,
			ExpectedAttempt:    rep.AttemptCount,
			ExpectedJobState:   rep.JobState,
			ExpectedJobAttempt: rep.JobAttempt,
			Budget:             1,
		}, recoverHandler)
		if !errors.Is(retryErr, mailrecover.ErrDenied) {
			t.Fatalf("plain retry on dispatching delivery = %v, want ErrDenied", retryErr)
		}

		confirmed, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID:                   uuid.New().String(),
			DeliveryID:           delID,
			Action:               mailrecover.ActionConfirmAccepted,
			Actor:                "oncall-operator",
			Reason:               "Verified provider acceptance after lost Tx 2",
			ExpectedStatus:       rep.Status,
			ExpectedAttempt:      rep.AttemptCount,
			ExpectedJobState:     rep.JobState,
			ExpectedJobAttempt:   rep.JobAttempt,
			ProviderName:         workerClient.ProviderName(),
			ProviderMessageID:    stored.ID,
			RequireProviderCheck: true,
		}, recoverHandler)
		check(t, err)
		if confirmed.Status != "accepted" || confirmed.ProviderMessageID != stored.ID {
			t.Fatalf("unexpected confirmed report: %+v", confirmed)
		}
		if mailSrv.Calls() != callsBefore {
			t.Fatalf("confirm_accepted triggered extra provider POST calls: %d -> %d", callsBefore, mailSrv.Calls())
		}
		if rows := queryMailBacklogRO(t, ctx, roConn, "invitation"); len(rows) != 0 {
			t.Fatalf("expected 0 backlog rows after confirm_accepted, got %+v", rows)
		}
	})

	t.Run("expired_mandatory_notice_caught_by_sql_and_reissued", func(t *testing.T) {
		_, delID := createInvitation(t, "expired-mandatory@example.test")
		_, err := admin.Exec(ctx, "UPDATE app.mail_deliveries SET send_by = now() - interval '1 minute' WHERE delivery_id = $1", delID)
		check(t, err)

		callsBefore := mailSrv.Calls()
		runWorkerUntil(t, "SELECT status = 'cancelled' AND cancel_reason = 'expired' FROM app.mail_deliveries WHERE delivery_id = $1", delID)
		if mailSrv.Calls() != callsBefore {
			t.Fatalf("expired delivery should make 0 provider POSTs, got %d", mailSrv.Calls()-callsBefore)
		}

		if rows := queryMailBacklogRO(t, ctx, roConn, ""); len(rows) != 0 {
			t.Fatalf("expected optional backlog query to ignore expired notice without mandatory filter, got %+v", rows)
		}
		backlog := queryMailBacklogRO(t, ctx, roConn, "invitation")
		if len(backlog) != 1 || backlog[0].deliveryID != delID || backlog[0].status != "cancelled" ||
			backlog[0].hadUncertain || backlog[0].cancelReason == nil || *backlog[0].cancelReason != "expired" ||
			backlog[0].jobState == nil || *backlog[0].jobState != "completed" {
			t.Fatalf("expected mandatory expired notice in backlog SQL, got %+v", backlog)
		}

		rep, err := mailrecover.Inspect(ctx, workerPool, delID, recoverHandler)
		check(t, err)
		if rep.HadUncertain || rep.Eligible == nil || !*rep.Eligible {
			t.Fatalf("expected eligible non-uncertain expired notice, got %+v", rep)
		}

		future := time.Now().UTC().Add(time.Hour)
		reissued, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID:                 uuid.New().String(),
			DeliveryID:         delID,
			Action:             mailrecover.ActionReissue,
			Actor:              "oncall-operator",
			Reason:             "Worker outage exceeded mandatory send window",
			DependentOutcome:   "Recipient still requires invitation notice",
			EvidenceRef:        "INC-W5-MAIL-1",
			ExpectedStatus:     rep.Status,
			ExpectedAttempt:    rep.AttemptCount,
			ExpectedJobState:   rep.JobState,
			ExpectedJobAttempt: rep.JobAttempt,
			ReissueSendBy:      future,
		}, recoverHandler)
		check(t, err)
		if reissued.ReplacementDeliveryID == "" {
			t.Fatal("reissue did not return replacement_delivery_id")
		}

		runWorkerUntil(t, "SELECT status = 'accepted' FROM app.mail_deliveries WHERE delivery_id = $1", reissued.ReplacementDeliveryID)
		if mailSrv.Calls() != callsBefore+1 {
			t.Fatalf("expected exactly 1 provider POST for replacement, got %d", mailSrv.Calls()-callsBefore)
		}
		if rows := queryMailBacklogRO(t, ctx, roConn, "invitation"); len(rows) != 0 {
			t.Fatalf("expected 0 backlog rows after replacement accepted, got %+v", rows)
		}
	})

	t.Run("exhausted_pre_send_429_triggers_metric_and_recovers_via_retry", func(t *testing.T) {
		_, delID := createInvitation(t, "exhausted-429@example.test")
		tag, err := admin.Exec(ctx, `UPDATE app.river_job SET max_attempts = 1
			WHERE kind = 'mail_send_v1' AND queue = 'mail' AND args @> jsonb_build_object('delivery_id', $1::text)`, delID)
		check(t, err)
		if tag.RowsAffected() != 1 {
			t.Fatalf("expected 1 river_job updated to max_attempts=1, got %d", tag.RowsAffected())
		}
		mailSrv.QueueFor(delID, mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"})

		runWorkerUntil(t, `SELECT EXISTS(
			SELECT 1 FROM app.river_job j
			JOIN app.mail_deliveries d ON d.river_job_id = j.id
			WHERE d.delivery_id = $1 AND j.state = 'discarded'
		)`, delID)

		counts := collectJobAttempts(t, ctx, reader)
		if counts["mail|mail_send_v1|failed|true"] < 1 {
			t.Fatalf("expected exhausted mail job metric, got %v", counts)
		}
		backlog := queryMailBacklogRO(t, ctx, roConn, "invitation")
		if len(backlog) != 1 || backlog[0].deliveryID != delID || backlog[0].status != "retryable" ||
			backlog[0].hadUncertain || backlog[0].jobState == nil || *backlog[0].jobState != "discarded" {
			t.Fatalf("unexpected exhausted 429 backlog row: %+v", backlog)
		}
		rep, err := mailrecover.Inspect(ctx, workerPool, delID, recoverHandler)
		check(t, err)
		if backlog[0].matchedJobID == nil || *backlog[0].matchedJobID != rep.RiverJobID ||
			rep.JobState != "discarded" || rep.LastErrorCode != "mail_rate_limited" {
			t.Fatalf("discarded job mismatch: id=%d state=%q reason=%q", rep.RiverJobID, rep.JobState, rep.LastErrorCode)
		}
		expect(t, roConn, `SELECT queue = 'mail' AND kind = 'mail_send_v1'
			AND job_state = 'discarded' AND attempt = max_attempts FROM diagnostics.river_jobs
			WHERE job_id = $1`, rep.RiverJobID)
		expect(t, roConn, `SELECT oldest_due IS NULL FROM diagnostics.river_backlog
			WHERE queue='mail' AND kind='mail_send_v1' AND job_state='discarded'`)
		expect(t, admin, `SELECT errors[cardinality(errors)]->>'error'='mail_rate_limited'
			FROM app.river_job WHERE id=$1`, rep.RiverJobID)
		retried, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID:                 uuid.New().String(),
			DeliveryID:         delID,
			Action:             mailrecover.ActionRetry,
			Actor:              "oncall-operator",
			Reason:             "Provider rate limit cleared; confirmed pre-send failure",
			ExpectedStatus:     rep.Status,
			ExpectedAttempt:    rep.AttemptCount,
			ExpectedJobState:   rep.JobState,
			ExpectedJobAttempt: rep.JobAttempt,
			Budget:             1,
		}, recoverHandler)
		check(t, err)
		if retried.JobState != "available" {
			t.Fatalf("expected available job after retry, got %+v", retried)
		}
		runWorkerUntil(t, "SELECT status = 'accepted' FROM app.mail_deliveries WHERE delivery_id = $1", delID)
		if rows := queryMailBacklogRO(t, ctx, roConn, "invitation"); len(rows) != 0 {
			t.Fatalf("expected 0 backlog rows after retry accepted, got %+v", rows)
		}
	})
}
