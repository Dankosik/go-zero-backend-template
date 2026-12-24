//go:build integration

package integration_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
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
}

func readSQLFile(t *testing.T, relPath string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "..", relPath))
	check(t, err)
	return string(data)
}

func splitSQLStatements(sqlText string) []string {
	var out []string
	for part := range strings.SplitSeq(sqlText, ";") {
		var kept []string
		for line := range strings.Lines(part) {
			trimmed := strings.TrimSpace(line)
			if trimmed == "" || strings.HasPrefix(trimmed, "--") {
				continue
			}
			kept = append(kept, line)
		}
		stmt := strings.TrimSpace(strings.Join(kept, ""))
		if stmt != "" {
			out = append(out, stmt)
		}
	}
	return out
}

func queryMailBacklogRO(t *testing.T, ctx context.Context, roConn *pgx.Conn, sqlText, mandatoryKinds string) []mailBacklogRow {
	t.Helper()
	tx, err := roConn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	check(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	if mandatoryKinds != "" {
		_, err = tx.Exec(ctx, "SELECT set_config('app.mandatory_mail_source_kinds', $1, true)", mandatoryKinds)
		check(t, err)
	}
	rows, err := tx.Query(ctx, sqlText)
	check(t, err)
	defer rows.Close()
	var out []mailBacklogRow
	for rows.Next() {
		var (
			row              mailBacklogRow
			deliveryKey      string
			sourceID         string
			dedupeScope      *string
			attemptCount     int64
			firstAttemptedAt *time.Time
			lastAttemptedAt  *time.Time
			sendBy           time.Time
			riverJobID       *int64
			matchedJobID     *int64
			jobAttempt       *int
			maxAttempts      *int
			opRef            *string
		)
		check(t, rows.Scan(
			&row.deliveryID, &deliveryKey, &row.sourceKind, &sourceID,
			&row.status, &row.cancelReason, &dedupeScope, &attemptCount,
			&row.hadUncertain, &row.effectiveUncertain, &row.uncertainSince,
			&firstAttemptedAt, &lastAttemptedAt, &sendBy, &riverJobID,
			&matchedJobID, &row.jobState, &jobAttempt, &maxAttempts, &opRef,
		))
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

	_, err = admin.Exec(ctx, `
		CREATE ROLE mail_diag_ro LOGIN PASSWORD 'diag-readonly-pw';
		GRANT CONNECT ON DATABASE invitations TO mail_diag_ro;
		GRANT USAGE ON SCHEMA app TO mail_diag_ro;
		GRANT SELECT (tenant_id, principal_id, operation, idempotency_key,
			comparison_version, response_version, http_status, accepted_at)
			ON app.request_receipt TO mail_diag_ro;
		GRANT SELECT (expires_at) ON app.river_leader TO mail_diag_ro;
		GRANT SELECT (id, queue, kind, state, attempt, max_attempts,
			scheduled_at, attempted_at, finalized_at, metadata, errors, args)
			ON app.river_job TO mail_diag_ro;
		GRANT SELECT ON app.mail_deliveries, app.mail_delivery_recovery TO mail_diag_ro;
	`)
	check(t, err)

	roCfg, err := pgx.ParseConfig(cluster.AdminDSN("invitations"))
	check(t, err)
	roCfg.User = "mail_diag_ro"
	roCfg.Password = "diag-readonly-pw"
	roConn, err := pgx.ConnectConfig(ctx, roCfg)
	check(t, err)
	defer roConn.Close(t.Context())

	if _, err := roConn.Exec(ctx, "SELECT email FROM app.invitations LIMIT 1"); func() bool {
		pgErr, ok := errors.AsType[*pgconn.PgError](err)
		return !ok || pgErr.Code != pgerrcode.InsufficientPrivilege
	}() {
		t.Fatalf("expected least-privilege diagnostic role to be denied app.invitations.email, got %v", err)
	}
	if _, err := roConn.Exec(ctx, "UPDATE app.mail_deliveries SET status = 'cancelled'"); func() bool {
		pgErr, ok := errors.AsType[*pgconn.PgError](err)
		return !ok || pgErr.Code != pgerrcode.InsufficientPrivilege
	}() {
		t.Fatalf("expected least-privilege diagnostic role to be denied UPDATE, got %v", err)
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

	mailSQL := readSQLFile(t, "docs/operations/sql/mail_backlog.sql")
	riverStmts := splitSQLStatements(readSQLFile(t, "docs/operations/sql/river_backlog.sql"))
	receiptSQL := readSQLFile(t, "docs/operations/sql/request_receipt_by_op_ref.sql")

	mailWorker := resendworker.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}
	recoverHandler := mailrecover.Handler{
		Prepare:            prepare.Prepare,
		Transport:          workerClient,
		Verify:             resendVerify(opClient),
		CheckAccess:        prepare.CheckSourceAccess,
		DispatchSettleWait: 100 * time.Millisecond,
	}

	createInvitation := func(tb *testing.T, email string) (string, string) {
		tb.Helper()
		invID := uuid.NewString()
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
			TenantID:    uuid.NewString(),
			PrincipalID: uuid.NewString(),
			Operation:   "invitations.create",
			Key:         uuid.NewString(),
		}
		_, err := admin.Exec(ctx, `INSERT INTO app.request_receipt
			(tenant_id, principal_id, operation, idempotency_key, comparison_version, intent, response_version, http_status, response)
			VALUES ($1, $2, $3, $4, 1, '{}'::jsonb, 1, 201, '{}'::jsonb)`,
			scope.TenantID, scope.PrincipalID, scope.Operation, scope.Key)
		check(t, err)

		_, delID := createInvitation(t, "normal-signal@example.test")
		runWorkerUntil(t, "SELECT status = 'accepted' FROM app.mail_deliveries WHERE delivery_id = $1", delID)

		if rows := queryMailBacklogRO(t, ctx, roConn, mailSQL, "invitation"); len(rows) != 0 {
			t.Fatalf("expected 0 backlog rows for completed delivery, got %+v", rows)
		}

		tx, err := roConn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		check(t, err)
		_, err = tx.Exec(ctx, "SELECT set_config('app.op_ref', $1, true)", scope.Ref())
		check(t, err)
		var operation string
		var compVer, respVer, httpStatus int64
		var acceptedAt time.Time
		check(t, tx.QueryRow(ctx, receiptSQL).Scan(&operation, &compVer, &respVer, &httpStatus, &acceptedAt))
		check(t, tx.Commit(ctx))
		if operation != "invitations.create" || httpStatus != 201 {
			t.Fatalf("unexpected op_ref receipt lookup: op=%q status=%d", operation, httpStatus)
		}

		if len(riverStmts) != 3 {
			t.Fatalf("expected 3 statements in river_backlog.sql, got %d", len(riverStmts))
		}
		var leaderPresent bool
		var leaderExpires *time.Time
		check(t, roConn.QueryRow(ctx, riverStmts[0]).Scan(&leaderPresent, &leaderExpires))

		var openRiver int
		rows, err := roConn.Query(ctx, riverStmts[1])
		check(t, err)
		for rows.Next() {
			openRiver++
		}
		rows.Close()
		check(t, rows.Err())
		if openRiver != 0 {
			t.Fatalf("expected 0 open River summary rows after completion, got %d", openRiver)
		}
		detailRows, err := roConn.Query(ctx, riverStmts[2])
		check(t, err)
		openDetail := 0
		for detailRows.Next() {
			openDetail++
		}
		detailRows.Close()
		check(t, detailRows.Err())
		if openDetail != 0 {
			t.Fatalf("expected 0 open River detail rows after completion, got %d", openDetail)
		}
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
			    uncertain_since = NULL,
			    last_attempted_at = now() - interval '30 seconds',
			    finalized_at = NULL
			WHERE delivery_id = $1`, delID)
		check(t, err)
		_, err = admin.Exec(ctx, `UPDATE app.river_job
			SET state = 'discarded', finalized_at = now()
			WHERE id = (SELECT river_job_id FROM app.mail_deliveries WHERE delivery_id = $1)`, delID)
		check(t, err)

		backlog := queryMailBacklogRO(t, ctx, roConn, mailSQL, "")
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
		if !rep.HadUncertain || rep.Status != "dispatching" || rep.UncertainSince != nil {
			t.Fatalf("unexpected mail-recover inspect report: %+v", rep)
		}

		callsBefore := mailSrv.Calls()
		_, retryErr := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID:                 uuid.NewString(),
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
			ID:                   uuid.NewString(),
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
		if rows := queryMailBacklogRO(t, ctx, roConn, mailSQL, "invitation"); len(rows) != 0 {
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

		if rows := queryMailBacklogRO(t, ctx, roConn, mailSQL, ""); len(rows) != 0 {
			t.Fatalf("expected optional backlog query to ignore expired notice without mandatory filter, got %+v", rows)
		}
		backlog := queryMailBacklogRO(t, ctx, roConn, mailSQL, "invitation")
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
			ID:                 uuid.NewString(),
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
		if rows := queryMailBacklogRO(t, ctx, roConn, mailSQL, "invitation"); len(rows) != 0 {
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
		backlog := queryMailBacklogRO(t, ctx, roConn, mailSQL, "invitation")
		if len(backlog) != 1 || backlog[0].deliveryID != delID || backlog[0].status != "retryable" ||
			backlog[0].hadUncertain || backlog[0].jobState == nil || *backlog[0].jobState != "discarded" {
			t.Fatalf("unexpected exhausted 429 backlog row: %+v", backlog)
		}
		var (
			riverJobID   int64
			riverQueue   string
			riverKind    string
			riverState   string
			riverAttempt int
			riverMax     int
			riverSched   time.Time
			riverAttAt   *time.Time
			riverFinAt   *time.Time
			riverOpRef   *string
			riverLastErr *string
		)
		check(t, roConn.QueryRow(ctx, riverStmts[2]).Scan(
			&riverJobID, &riverQueue, &riverKind, &riverState,
			&riverAttempt, &riverMax, &riverSched, &riverAttAt,
			&riverFinAt, &riverOpRef, &riverLastErr,
		))
		if riverQueue != "mail" || riverKind != "mail_send_v1" || riverState != "discarded" || riverLastErr == nil || *riverLastErr == "" {
			t.Fatalf("unexpected river_backlog.sql detail row: queue=%q kind=%q state=%q err=%v", riverQueue, riverKind, riverState, riverLastErr)
		}

		rep, err := mailrecover.Inspect(ctx, workerPool, delID, recoverHandler)
		check(t, err)
		retried, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID:                 uuid.NewString(),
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
		if rows := queryMailBacklogRO(t, ctx, roConn, mailSQL, "invitation"); len(rows) != 0 {
			t.Fatalf("expected 0 backlog rows after retry accepted, got %+v", rows)
		}
	})
}
