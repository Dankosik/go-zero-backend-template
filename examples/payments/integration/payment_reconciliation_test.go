//go:build integration

package integration_test

import (
	"encoding/json/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/payments/httpprovider"
	payapp "example.com/backend/examples/payments/internal/app"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/examples/payments/provider"
	payrecover "example.com/backend/examples/payments/recover"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/paymenttest"
	"example.com/backend/tests/fixtures/pgtest"
)

type paymentSuite struct {
	cluster      *pgtest.Cluster
	payAdmin     *pgx.Conn
	provAdmin    *pgx.Conn
	appCfg       postgres.Config
	workerCfg    postgres.Config
	appPool      *pgxpool.Pool
	workerPool   *pgxpool.Pool
	provPool     *pgxpool.Pool
	sim          *paymenttest.Server
	workerClient *httpprovider.Client
	opClient     *httpprovider.Client
	paySvc       *svc.Service
	apiBin       string
	workerBin    string
	recoverBin   string
	actor        svc.Actor
}

func newPaymentSuite(t *testing.T) *paymentSuite {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "..", "payments", "app,worker")
	cluster.Prepare(t, "provider", "app")

	ctx := t.Context()
	payAdmin := connectAdmin(t, ctx, cluster.AdminDSN("payments"))
	provAdmin := connectAdmin(t, ctx, cluster.AdminDSN("provider"))
	check(t, paymenttest.Provision(ctx, provAdmin))

	verifyBytes, err := os.ReadFile("../verify.sql")
	check(t, err)
	var verifyOK bool
	check(t, payAdmin.QueryRow(ctx, string(verifyBytes)).Scan(&verifyOK))
	if !verifyOK {
		t.Fatal("payments verify.sql returned false")
	}

	appCfg := cluster.Config("payments_app")
	workerCfg := cluster.Config("payments_worker")
	provCfg := cluster.Config("provider_app")

	appPool := openPool(t, "payments", appCfg)
	workerPool := openWorkerPool(t, "payments", workerCfg)
	provPool := openPool(t, "provider", provCfg)

	sim := paymenttest.Start(t, provPool)
	s := &paymentSuite{
		cluster:    cluster,
		payAdmin:   payAdmin,
		provAdmin:  provAdmin,
		appCfg:     appCfg,
		workerCfg:  workerCfg,
		appPool:    appPool,
		workerPool: workerPool,
		provPool:   provPool,
		sim:        sim,
		actor: svc.Actor{
			TenantID:    "10000000-0000-4000-8000-0000000000aa",
			PrincipalID: "20000000-0000-4000-8000-0000000000bb",
		},
	}
	s.workerClient = s.newProviderClient(t, sim.Config())
	s.opClient = s.newProviderClient(t, sim.OperatorConfig())

	s.paySvc, err = svc.New(appPool)
	check(t, err)
	check(t, s.paySvc.CheckAccess(ctx))

	binDir := t.TempDir()
	s.apiBin = filepath.Join(binDir, "payments-api")
	s.workerBin = filepath.Join(binDir, "payments-worker")
	s.recoverBin = filepath.Join(binDir, "payment-recover")
	for _, b := range []struct{ out, pkg string }{
		{s.apiBin, "../cmd/api"},
		{s.workerBin, "../cmd/worker"},
		{s.recoverBin, "../cmd/payment-recover"},
	} {
		cmd := exec.CommandContext(ctx, "go", "build", "-o", b.out, b.pkg)
		if out, buildErr := cmd.CombinedOutput(); buildErr != nil {
			t.Fatalf("build %s: %v\n%s", b.pkg, buildErr, out)
		}
	}
	return s
}

func (*paymentSuite) newProviderClient(t *testing.T, cfg httpprovider.Config) *httpprovider.Client {
	t.Helper()
	client, err := httpprovider.New(cfg)
	check(t, err)
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func (*paymentSuite) mountLocal(t *testing.T, service *svc.Service, actor svc.Actor) http.HandlerFunc {
	t.Helper()
	srv, err := payapp.Mount(local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 16,
	}, service, actor)
	check(t, err)
	t.Cleanup(srv.Routes.Stop)
	router, err := rest.NewServerless(srv.Routes)
	check(t, err)
	return router.Serve
}

func (s *paymentSuite) execOne(t *testing.T, sql string, args ...any) {
	t.Helper()
	tag, err := s.payAdmin.Exec(t.Context(), sql, args...)
	check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatalf("expected 1 affected row for %s, got %d", sql, tag.RowsAffected())
	}
}

func (s *paymentSuite) resumePayment(t *testing.T, paymentID string) {
	t.Helper()
	tag, err := s.payAdmin.Exec(t.Context(), `UPDATE app.river_job SET state='available', scheduled_at=now()
		WHERE args @> jsonb_build_object('payment_id', $1::text) AND state IN ('available', 'retryable', 'scheduled')`, paymentID)
	check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatalf("expected one open payment job for %s, got %d", paymentID, tag.RowsAffected())
	}
}

func (s *paymentSuite) reclaimPaymentJob(t *testing.T, paymentID string) {
	t.Helper()
	tag, err := s.payAdmin.Exec(t.Context(), `UPDATE app.river_job SET state='available', scheduled_at=now()
		WHERE args @> jsonb_build_object('payment_id', $1::text) AND state IN ('running', 'available', 'retryable', 'scheduled')`, paymentID)
	check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatalf("expected one active or open payment job for %s, got %d", paymentID, tag.RowsAffected())
	}
}

func (s *paymentSuite) assertFacts(t *testing.T, reservationID string, wantSucceeded, wantDeclined int) {
	t.Helper()
	var succ, dec int
	check(t, s.payAdmin.QueryRow(t.Context(), `SELECT
		count(*) FILTER (WHERE outcome = 'succeeded'),
		count(*) FILTER (WHERE outcome = 'declined')
		FROM app.payment_facts WHERE tenant_id = $1 AND reservation_id = $2`, s.actor.TenantID, reservationID).Scan(&succ, &dec))
	if succ != wantSucceeded || dec != wantDeclined {
		t.Fatalf("facts for reservation %s: succeeded=%d declined=%d, want %d/%d",
			reservationID, succ, dec, wantSucceeded, wantDeclined)
	}
}

func (s *paymentSuite) assertCounts(t *testing.T, reservationID string, wantCmd, wantInq, wantDebits int) {
	t.Helper()
	cmds, inqs, debits, err := s.sim.CountsForReservation(t.Context(), reservationID)
	check(t, err)
	if cmds != wantCmd || inqs != wantInq || debits != wantDebits {
		t.Fatalf("provider counts for %s: commands=%d inquiries=%d debits=%d, want %d/%d/%d",
			reservationID, cmds, inqs, debits, wantCmd, wantInq, wantDebits)
	}
}

func (s *paymentSuite) recoverHandler(prov provider.Provider) payrecover.Handler {
	return payrecover.Handler{
		Provider:           prov,
		Verify:             s.opClient.VerifyCharge,
		OnSettledTx:        payworker.RecordFactTx,
		DispatchSettleWait: 10 * time.Millisecond,
	}
}

func (s *paymentSuite) startPayment(t *testing.T, resID, orderID string, amount int64, token string) svc.AcceptedPayment {
	t.Helper()
	acc, _, err := s.paySvc.StartPayment(t.Context(), s.actor, uuid.New().String(), svc.StartRequest{
		ReservationID: resID, OrderID: orderID, AmountMinor: amount, Currency: "USD", PaymentToken: token,
	})
	check(t, err)
	return acc
}

func (s *paymentSuite) startEscalatedPayment(t *testing.T, client *httpprovider.Client, maxAttempts int, charge paymenttest.ChargeAction) (string, string, string, int64) {
	t.Helper()
	ctx := t.Context()
	resID, orderID := uuid.New().String(), uuid.New().String()
	acc := s.startPayment(t, resID, orderID, 3500, "tok_synth_ok")
	s.execOne(t, `UPDATE app.river_job SET max_attempts=2 WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
	s.sim.QueueCharge(acc.PaymentID, charge)
	s.sim.QueueInquiry(acc.PaymentID, paymenttest.InquiryAction{Status: http.StatusServiceUnavailable, ErrorCode: "upstream_down"})
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, client, 50*time.Millisecond,
		`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
	s.resumePayment(t, acc.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, client, 50*time.Millisecond,
		`SELECT p.status='needs_reconciliation' AND j.state='cancelled' AND j.attempt=2
			FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
			WHERE p.payment_id=$1`, acc.PaymentID)
	var jobID int64
	check(t, s.payAdmin.QueryRow(ctx, `UPDATE app.river_job SET max_attempts=$2 WHERE args @> jsonb_build_object('payment_id', $1::text) RETURNING id`, acc.PaymentID, maxAttempts).Scan(&jobID))
	return resID, orderID, acc.PaymentID, jobID
}

func (s *paymentSuite) seedPostLagUncertain(t *testing.T, client *httpprovider.Client, amount, dispatchCount int64, lastDispatchedExpr string) (string, string) {
	t.Helper()
	resID := uuid.New().String()
	acc := s.startPayment(t, resID, uuid.New().String(), amount, "tok_synth_ok")
	prepared, err := client.PrepareCharge(provider.ChargeRequest{
		PaymentID: acc.PaymentID, ReservationID: resID, AmountMinor: amount, Currency: "USD", PaymentToken: "tok_synth_ok",
	})
	check(t, err)
	s.execOne(t, `UPDATE app.payments
		SET status='uncertain', dedupe_scope=$2, request_sha256=$3, dispatch_count=$4, inquiry_count=2,
			first_dispatched_at=now() - interval '2 minutes', last_dispatched_at=`+lastDispatchedExpr+`,
			uncertain_since=now() - interval '2 minutes', not_found_since=now() - interval '2 minutes',
			last_inquired_at=now() - interval '30 seconds', last_error_code='payment_not_found'
		WHERE payment_id=$1`, acc.PaymentID, client.Capabilities().DedupeScope, prepared.RequestSHA256[:], dispatchCount)
	return resID, acc.PaymentID
}

func (s *paymentSuite) writeAPIConfig(t *testing.T, listenAddr string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "api.yaml")
	raw, err := json.Marshal(map[string]any{
		"Profile":       "local",
		"ListenOn":      listenAddr,
		"TimeoutMillis": 2000,
		"MaxBytes":      4096,
		"MaxConcurrent": 16,
		"TenantID":      s.actor.TenantID,
		"PrincipalID":   s.actor.PrincipalID,
		"Postgres":      s.appCfg,
	})
	check(t, err)
	check(t, os.WriteFile(p, raw, 0o600))
	return p
}

func (s *paymentSuite) writeWorkerConfig(t *testing.T, provCfg httpprovider.Config) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "worker.yaml")
	raw, err := json.Marshal(map[string]any{
		"Postgres":                 s.workerCfg,
		"Provider":                 provCfg,
		"DispatchSettleWaitMillis": 50,
	})
	check(t, err)
	check(t, os.WriteFile(p, raw, 0o600))
	return p
}

func (s *paymentSuite) openGatedPool(t *testing.T, role string, worker bool, tracer pgx.QueryTracer) (*pgtest.Gate, *pgxpool.Pool) {
	t.Helper()
	ctx := t.Context()
	gate := s.cluster.Gate(t, role)
	var basePool *pgxpool.Pool
	if worker {
		basePool = openWorkerPool(t, "payments", gate.Config)
	} else {
		basePool = openPool(t, "payments", gate.Config)
	}
	tracedCfg := basePool.Config()
	tracedCfg.ConnConfig.Tracer = tracer
	tracedPool, err := pgxpool.NewWithConfig(ctx, tracedCfg)
	check(t, err)
	t.Cleanup(tracedPool.Close)
	return gate, tracedPool
}

func TestPaymentReconciliationSuite(t *testing.T) {
	s := newPaymentSuite(t)

	t.Run("newPaymentRequiresOrder", s.testNewPaymentRequiresOrder)
	t.Run("lostReplyAfterCommitAndProcessRestart", s.testLostReplyAfterCommitAndProcessRestart)
	t.Run("normalSuccessAndDefinitiveDeclineControls", s.testNormalSuccessAndDefinitiveDeclineControls)
	t.Run("ambiguousDeclineAfterDebit", s.testAmbiguousDeclineAfterDebit)
	t.Run("invalidEvidenceUntilVerifiedInquiry", s.testInvalidEvidenceUntilVerifiedInquiry)
	t.Run("legacyChargeRequiresExactVerifiedReference", s.testLegacyChargeRequiresExactVerifiedReference)
	t.Run("temporaryUnknownProcessingLaggedLookupAndOperatorRecovery", s.testTemporaryUnknownProcessingLaggedLookupAndOperatorRecovery)
	t.Run("guardedIdempotentReplayPayloadDriftAndOperatorActions", s.testGuardedIdempotentReplayPayloadDriftAndOperatorActions)
	t.Run("concurrentUserRetryAndZombieWorkerFencing", s.testConcurrentUserRetryAndZombieWorkerFencing)
	t.Run("guardsForScopeDriftExpiredWindowZeroCapabilityKeyRotationAndLostTx0Commit", s.testGuardsForScopeDriftExpiredWindowZeroCapabilityKeyRotationAndLostTx0Commit)
	t.Run("expiredRetryAfterLastProviderRefusal", s.testExpiredRetryAfterLastProviderRefusal)
	t.Run("edgeCasesAndRegressionGuards", s.testEdgeCasesAndRegressionGuards)
	t.Run("reviewDefectRegressions", s.testReviewDefectRegressions)
	t.Run("decisionHistoryOrderDistinctFieldsReplayAndConflict", s.testDecisionHistoryOrderDistinctFieldsReplayAndConflict)
	t.Run("recoveryReplaySettledTransitionProviderRedactionAndInterrupt", s.testRecoveryReplaySettledTransitionProviderRedactionAndInterrupt)
	t.Run("recordFactTxNullMatrixUTCAndIdempotentReplay", s.testRecordFactTxNullMatrixUTCAndIdempotentReplay)
	t.Run("preSendPrecisionLostInquiryBoundariesAndTelemetryRedaction", s.testPreSendPrecisionLostInquiryBoundariesAndTelemetryRedaction)
	t.Run("requeueInquiryCapPreDispatchBudgetRaceAndLostCommitReplay", s.testRequeueInquiryCapPreDispatchBudgetRaceAndLostCommitReplay)
	t.Run("connectionOwnershipAndCommitAbort", s.testConnectionOwnershipAndCommitAbort)
	t.Run("permanentRejectionAfterUncertainEscalatesWithoutDeclining", s.testPermanentRejectionAfterUncertainEscalatesWithoutDeclining)
	t.Run("directPostChargeMismatchEscalatesWithoutSettling", s.testDirectPostChargeMismatchEscalatesWithoutSettling)
	t.Run("knownChargeIDInquiryNotFoundEscalatesAnd503StaysProcessing", s.testKnownChargeIDInquiryNotFoundEscalatesAnd503StaysProcessing)
	t.Run("workerDispatchCapSettleWaitAndPrepareTxGuards", s.testWorkerDispatchCapSettleWaitAndPrepareTxGuards)
	t.Run("getPaymentPrincipalIsolation", s.testGetPaymentPrincipalIsolation)
	t.Run("concurrentEqualIdempotencyKeyRaceReplaysSinglePayment", s.testConcurrentEqualIdempotencyKeyRaceReplaysSinglePayment)
}
