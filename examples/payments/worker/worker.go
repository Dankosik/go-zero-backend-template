package payworker

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"math"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/provider"
	jobs "example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	defaultPrepareTimeout     = 1500 * time.Millisecond
	maxPrepareTimeout         = 3 * time.Second
	defaultCallTimeout        = 5 * time.Second
	maxCallTimeout            = 7 * time.Second
	maxWorkTimeout            = 8500 * time.Millisecond
	defaultDispatchSettleWait = 15 * time.Second
	defaultMaxDispatch        = int64(2)
	DefaultSoftStop           = 6 * time.Second
	DefaultDrain              = 8 * time.Second
	DefaultShutdown           = 10 * time.Second
	maxDurationMillis         = math.MaxInt64 / int64(time.Millisecond)
)

func ParseDispatchConfig(settleWaitMillis, maxAttempts int64) (time.Duration, bool) {
	if settleWaitMillis < 0 || settleWaitMillis > maxDurationMillis || maxAttempts < 0 {
		return 0, false
	}
	return time.Duration(settleWaitMillis) * time.Millisecond, true
}

const (
	EvidenceProviderDirect   = "provider_direct"
	EvidenceProviderInquiry  = "provider_inquiry"
	EvidenceOperatorVerified = "operator_verified"
	EvidenceOperatorAsserted = "operator_asserted"
	EvidencePreSendRejected  = "pre_send_rejected"
)

type Payment struct {
	ID            string
	TenantID      string
	PrincipalID   string
	ReservationID string
	OrderID       string
	AmountMinor   int64
	Currency      string
	PaymentToken  string
	PayBy         time.Time
}

type Prepared struct {
	Eligible     bool
	RetryErr     error
	DeclineCode  string
	PaymentToken string
}

func Ready(paymentToken string) Prepared {
	return Prepared{
		Eligible:     true,
		PaymentToken: paymentToken,
	}
}

func DeclineBeforeSend(code string) Prepared {
	return Prepared{
		Eligible:    false,
		DeclineCode: code,
	}
}

func RetryPrepare(err error) Prepared {
	if err == nil {
		err = payenqueue.ErrSourceUnavailable
	}
	return Prepared{RetryErr: err}
}

type Outcome struct {
	EventID          string
	TenantID         string
	PaymentID        string
	ReservationID    string
	OrderID          string
	Status           provider.ChargeStatus
	ProviderName     string
	ProviderChargeID string
	DeclineCode      string
	EvidenceSource   string
	DecidedAt        time.Time
}

type OnSettledTx func(ctx context.Context, tx pgx.Tx, outcome Outcome) error

func RecordFactTx(ctx context.Context, tx pgx.Tx, o Outcome) error {
	o.DecidedAt = o.DecidedAt.UTC()
	_, err := tx.Exec(ctx, `INSERT INTO app.payment_facts
		(event_id, tenant_id, payment_id, reservation_id, order_id, outcome, provider_name, provider_charge_id, decline_code, evidence_source, decided_at)
		VALUES (@EventID, @TenantID, @PaymentID, @ReservationID, NULLIF(@OrderID::text, '')::uuid,
			@Status, NULLIF(@ProviderName::text, ''), NULLIF(@ProviderChargeID::text, ''), NULLIF(@DeclineCode::text, ''), @EvidenceSource, @DecidedAt)
		ON CONFLICT (payment_id) DO NOTHING`, pgx.StrictStructArgs(o))
	return err
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return jobs.ErrAccess
	}
	var ok bool
	err := pool.QueryRow(ctx, `SELECT has_table_privilege('app.payments', 'SELECT')
		AND NOT EXISTS (SELECT order_id FROM app.payments WHERE false)
		AND (SELECT bool_and(has_column_privilege('app.payments', col, 'UPDATE'))
			FROM unnest(ARRAY['payment_token','status','dedupe_scope','request_sha256','active_attempt_id',
				'dispatch_count','inquiry_count','first_dispatched_at','last_dispatched_at',
				'last_inquired_at','uncertain_since','not_found_since','provider_name',
				'provider_charge_id','provider_replayed','decline_code','evidence_source',
				'outcome_event_id','last_error_code','river_job_id','finalized_at']) AS col)`).Scan(&ok)
	if err != nil || !ok {
		return jobs.ErrAccess
	}
	return nil
}

func CheckFactAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return jobs.ErrAccess
	}
	var ok bool
	err := pool.QueryRow(ctx, `SELECT has_table_privilege('app.payment_facts', 'INSERT')
		AND has_column_privilege('app.payment_facts', 'tenant_id', 'INSERT')
		AND has_column_privilege('app.payment_facts', 'order_id', 'INSERT')`).Scan(&ok)
	if err != nil || !ok {
		return jobs.ErrAccess
	}
	return nil
}

type Worker struct {
	river.WorkerDefaults[payenqueue.Args]
	Pool                *pgxpool.Pool
	Provider            provider.Provider
	PrepareTx           func(ctx context.Context, tx pgx.Tx, p Payment) (Prepared, error)
	OnSettledTx         OnSettledTx
	PrepareTimeout      time.Duration
	CallTimeout         time.Duration
	DispatchSettleWait  time.Duration
	MaxDispatchAttempts int64
}

func (w *Worker) prepareTimeout() time.Duration {
	return cmp.Or(w.PrepareTimeout, defaultPrepareTimeout)
}

func (w *Worker) callTimeout() time.Duration {
	return cmp.Or(w.CallTimeout, defaultCallTimeout)
}

func (w *Worker) dispatchSettleWait() time.Duration {
	return cmp.Or(w.DispatchSettleWait, defaultDispatchSettleWait)
}

func (w *Worker) maxDispatchAttempts() int64 {
	return cmp.Or(w.MaxDispatchAttempts, defaultMaxDispatch)
}

func (w *Worker) ValidateWorker() error {
	if w == nil || w.Pool == nil || w.Provider == nil {
		return jobs.ErrRegistry
	}
	if w.PrepareTimeout < 0 || w.PrepareTimeout > maxPrepareTimeout {
		return jobs.ErrRegistry
	}
	if w.CallTimeout < 0 || w.CallTimeout > maxCallTimeout {
		return jobs.ErrRegistry
	}
	if w.prepareTimeout()+w.callTimeout() > maxWorkTimeout {
		return jobs.ErrRegistry
	}
	if w.DispatchSettleWait < 0 || w.MaxDispatchAttempts < 0 {
		return jobs.ErrRegistry
	}
	caps := w.Provider.Capabilities()
	if caps.IdempotencyWindow < 0 || caps.LookupLagGrace < 0 {
		return jobs.ErrRegistry
	}
	if !strict.CleanOptionalTrimmed(caps.DedupeScope, provider.MaxDedupeScopeBytes) {
		return jobs.ErrRegistry
	}
	if caps.IdempotencyWindow > 0 && caps.DedupeScope == "" {
		return jobs.ErrRegistry
	}
	if caps.LookupByReference && caps.DedupeScope == "" {
		return jobs.ErrRegistry
	}
	return nil
}

type attemptMode int

const (
	modeDone attemptMode = iota
	modeCharge
	modeInquire
)

type claimResult struct {
	mode             attemptMode
	paymentID        uuid.UUID
	attemptID        uuid.UUID
	payment          Payment
	providerChargeID string
	send             func(ctx context.Context) (provider.ChargeResult, error)
}

func (w *Worker) Work(ctx context.Context, job *river.Job[payenqueue.Args]) error {
	ctx, span := startAttempt(ctx, job.Metadata, job.Attempt > 1)
	defer span.End()
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	paymentID, ok := strict.ParseUUID(job.Args.PaymentID)
	if !ok || job.Queue != payenqueue.Queue {
		return river.JobCancel(payenqueue.ErrRejected)
	}
	claim, err := w.beginAttempt(ctx, job, paymentID)
	if err != nil || claim.mode == modeDone {
		return err
	}
	callCtx, cancel := context.WithTimeout(ctx, w.callTimeout())
	defer cancel()
	switch claim.mode {
	case modeCharge:
		res, sendErr := claim.send(callCtx)
		return w.finishCharge(ctx, job, claim, res, sendErr)
	case modeInquire:
		res, inqErr := w.Provider.Inquire(callCtx, paymentID.String(), claim.providerChargeID)
		return w.finishInquiry(ctx, job, claim, res, inqErr)
	default:
		return payenqueue.ErrUnconfirmed
	}
}

func uncertainState(status string, firstDispatched, lastDispatched, uncertainSince *time.Time, dbNow time.Time) (time.Time, bool) {
	if status != "dispatching" && status != "reconciling" && status != "uncertain" && uncertainSince == nil {
		return time.Time{}, false
	}
	return *cmp.Or(uncertainSince, lastDispatched, firstDispatched, &dbNow), true
}

type lockedPayment struct {
	paymentID        string
	TenantID         string     `db:"tenant_id"`
	PrincipalID      string     `db:"principal_id"`
	ReservationID    string     `db:"reservation_id"`
	OrderID          string     `db:"order_id"`
	AmountMinor      int64      `db:"amount_minor"`
	Currency         string     `db:"currency"`
	PaymentToken     string     `db:"payment_token"`
	PayBy            time.Time  `db:"pay_by"`
	Status           string     `db:"status"`
	SavedScope       string     `db:"dedupe_scope"`
	SavedHash        []byte     `db:"request_sha256"`
	DispatchCount    int64      `db:"dispatch_count"`
	FirstDispatched  *time.Time `db:"first_dispatched_at"`
	LastDispatched   *time.Time `db:"last_dispatched_at"`
	LastInquired     *time.Time `db:"last_inquired_at"`
	UncertainSince   *time.Time `db:"uncertain_since"`
	NotFoundSince    *time.Time `db:"not_found_since"`
	ProviderChargeID string     `db:"provider_charge_id"`
	LastErrorCode    string     `db:"last_error_code"`
	DBNow            time.Time  `db:"db_now"`
}

func (r lockedPayment) payment() Payment {
	return Payment{
		ID:            r.paymentID,
		TenantID:      r.TenantID,
		PrincipalID:   r.PrincipalID,
		ReservationID: r.ReservationID,
		OrderID:       r.OrderID,
		AmountMinor:   r.AmountMinor,
		Currency:      r.Currency,
		PaymentToken:  r.PaymentToken,
		PayBy:         r.PayBy,
	}
}

type attemptTx struct {
	w                *Worker
	tx               pgx.Tx
	job              *river.Job[payenqueue.Args]
	paymentID        uuid.UUID
	attemptID        uuid.UUID
	row              lockedPayment
	payment          Payment
	caps             provider.Capabilities
	uncertainAt      *time.Time
	hadUncertain     bool
	existingChargeID string
	fallbackErr      error
}

type settlementSpec struct {
	status           provider.ChargeStatus
	providerName     string
	providerChargeID string
	declineCode      string
	evidenceSource   string
	replayed         bool
}

func (w *Worker) beginAttempt(ctx context.Context, job *river.Job[payenqueue.Args], paymentID uuid.UUID) (claimResult, error) {
	tx, err := w.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()

	row, err := lockPaymentForAttempt(ctx, tx, paymentID)
	if err != nil {
		return claimResult{}, err
	}
	a := attemptTx{
		w:         w,
		tx:        tx,
		job:       job,
		paymentID: paymentID,
		row:       row,
		payment:   row.payment(),
		caps:      w.Provider.Capabilities(),
	}
	if res, handled, err := a.handleTerminalPayment(ctx); handled {
		return res, err
	}
	if effectiveUncertain, ok := uncertainState(row.Status, row.FirstDispatched, row.LastDispatched, row.UncertainSince, row.DBNow); ok {
		a.uncertainAt = new(effectiveUncertain)
	}
	if row.ProviderChargeID != "" {
		return a.beginKnownChargeInquiry(ctx)
	}
	if a.uncertainAt != nil {
		return a.beginUncertainPayment(ctx)
	}
	return a.beginFreshPayment(ctx)
}

func lockPaymentForAttempt(ctx context.Context, tx pgx.Tx, paymentID uuid.UUID) (lockedPayment, error) {
	rows, err := tx.Query(ctx, `SELECT tenant_id::text, principal_id::text, reservation_id::text,
			COALESCE(order_id::text, '') AS order_id, amount_minor, currency,
			COALESCE(payment_token, '') AS payment_token, pay_by, status,
			COALESCE(dedupe_scope, '') AS dedupe_scope, request_sha256,
			dispatch_count, first_dispatched_at, last_dispatched_at, last_inquired_at,
			uncertain_since, not_found_since, COALESCE(provider_charge_id, '') AS provider_charge_id,
			COALESCE(last_error_code, '') AS last_error_code, clock_timestamp() AS db_now
		FROM app.payments
		WHERE payment_id = $1
		FOR UPDATE`, paymentID)
	if err != nil {
		return lockedPayment{}, preSendError(ctx, err)
	}
	row, err := pgx.CollectOneRow(rows, pgx.RowToStructByName[lockedPayment])
	if errors.Is(err, pgx.ErrNoRows) {
		return lockedPayment{}, river.JobCancel(payenqueue.ErrRejected)
	}
	if err != nil {
		return lockedPayment{}, preSendError(ctx, err)
	}
	row.paymentID = paymentID.String()
	return row, nil
}

func (a *attemptTx) handleTerminalPayment(ctx context.Context) (claimResult, bool, error) {
	switch a.row.Status {
	case "succeeded", "declined":
		if err := a.completeAndCommit(ctx); err != nil {
			return claimResult{}, true, preSendError(ctx, err)
		}
		return claimResult{mode: modeDone}, true, nil
	case "needs_reconciliation":
		return claimResult{}, true, river.JobCancel(payenqueue.ErrReconciliationRequired)
	default:
		return claimResult{}, false, nil
	}
}

func (a *attemptTx) beginKnownChargeInquiry(ctx context.Context) (claimResult, error) {
	if a.row.SavedScope != "" && a.row.SavedScope != EffectiveScope(a.caps) {
		return a.escalateAndCancel(ctx, payenqueue.ErrReconciliationRequired)
	}
	return a.startInquiry(ctx)
}

func (a *attemptTx) beginUncertainPayment(ctx context.Context) (claimResult, error) {
	row := a.row
	if row.SavedScope == "" || a.caps.DedupeScope == "" || row.SavedScope != a.caps.DedupeScope || !a.caps.LookupByReference {
		return a.escalateAndCancel(ctx, payenqueue.ErrReconciliationRequired)
	}
	postLagConfirmed := row.Status == "uncertain" &&
		row.NotFoundSince != nil &&
		row.DBNow.Sub(*row.NotFoundSince) >= a.caps.LookupLagGrace &&
		row.LastInquired != nil &&
		row.LastInquired.Sub(*row.NotFoundSince) >= a.caps.LookupLagGrace &&
		row.LastErrorCode == payenqueue.ErrNotFound.Error()
	if !postLagConfirmed {
		return a.startInquiry(ctx)
	}
	replayEligible := a.caps.IdempotencyWindow > 0 &&
		row.DBNow.Sub(*a.uncertainAt) < a.caps.IdempotencyWindow &&
		row.DBNow.Before(row.PayBy) &&
		row.DispatchCount < a.w.maxDispatchAttempts()
	if !replayEligible {
		return a.escalateAndCancel(ctx, payenqueue.ErrReconciliationRequired)
	}
	settleElapsed := row.LastDispatched == nil || row.DBNow.Sub(*row.LastDispatched) >= a.w.dispatchSettleWait()
	if !settleElapsed {
		if a.job.Attempt >= a.job.MaxAttempts {
			return a.escalateAndCancel(ctx, payenqueue.ErrReconciliationRequired)
		}
		return claimResult{}, payenqueue.ErrInFlight
	}
	return a.startGuardedPost(ctx)
}

func (a *attemptTx) beginFreshPayment(ctx context.Context) (claimResult, error) {
	if !a.row.DBNow.Before(a.payment.PayBy) {
		if err := a.declinePreSendAndComplete(ctx, "expired_before_dispatch"); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{mode: modeDone}, nil
	}
	prepared, prepErr := a.preparePayment(ctx)
	if prepErr != nil {
		return claimResult{}, preSendError(ctx, prepErr)
	}
	if prepared.RetryErr != nil {
		if err := a.markPrepareRetry(ctx, prepared.RetryErr); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{}, prepared.RetryErr
	}
	if !prepared.Eligible {
		code := cmp.Or(strings.TrimSpace(prepared.DeclineCode), "ineligible_before_dispatch")
		if err := a.declinePreSendAndComplete(ctx, code); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{mode: modeDone}, nil
	}

	attemptID := uuid.NewV7()
	outbound, err := a.w.Provider.PrepareCharge(provider.ChargeRequest{
		PaymentID:     a.payment.ID,
		ReservationID: a.payment.ReservationID,
		AmountMinor:   a.payment.AmountMinor,
		Currency:      a.payment.Currency,
		PaymentToken:  prepared.PaymentToken,
		AttemptID:     attemptID.String(),
	})
	var zeroHash [sha256.Size]byte
	if err != nil || outbound.Send == nil || outbound.RequestSHA256 == zeroHash {
		if err := a.declinePreSendAndComplete(ctx, "invalid_payment_request"); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{mode: modeDone}, nil
	}

	tag, err := a.tx.Exec(ctx, `WITH decision AS (SELECT clock_timestamp() AS now)
		UPDATE app.payments p
		SET status = 'dispatching',
			dedupe_scope = $2,
			request_sha256 = $3,
			active_attempt_id = $4,
			dispatch_count = p.dispatch_count + 1,
			first_dispatched_at = COALESCE(p.first_dispatched_at, decision.now),
			last_dispatched_at = decision.now,
			river_job_id = $5
		FROM decision
		WHERE p.payment_id = $1
			AND decision.now < p.pay_by`,
		a.paymentID, EffectiveScope(a.caps), outbound.RequestSHA256[:], attemptID, a.job.ID)
	if err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	if tag.RowsAffected() == 0 {
		if err := a.declinePreSendAndComplete(ctx, "expired_before_dispatch"); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{mode: modeDone}, nil
	}
	if err := postgres.Commit(ctx, a.tx); err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	return claimResult{mode: modeCharge, paymentID: a.paymentID, attemptID: attemptID, payment: a.payment, send: outbound.Send}, nil
}

func (a *attemptTx) startInquiry(ctx context.Context) (claimResult, error) {
	attemptID := uuid.NewV7()
	if _, err := a.tx.Exec(ctx, `UPDATE app.payments
		SET status = 'reconciling',
			active_attempt_id = $2,
			inquiry_count = inquiry_count + 1,
			last_inquired_at = clock_timestamp(),
			uncertain_since = COALESCE(uncertain_since, $3::timestamptz),
			last_error_code = NULL,
			river_job_id = $4
		WHERE payment_id = $1`, a.paymentID, attemptID, a.uncertainAt, a.job.ID); err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	if err := postgres.Commit(ctx, a.tx); err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	return claimResult{
		mode:             modeInquire,
		paymentID:        a.paymentID,
		attemptID:        attemptID,
		payment:          a.payment,
		providerChargeID: a.row.ProviderChargeID,
	}, nil
}

func (a *attemptTx) startGuardedPost(ctx context.Context) (claimResult, error) {
	prepared, prepErr := a.preparePayment(ctx)
	if prepErr != nil {
		return claimResult{}, preSendError(ctx, prepErr)
	}
	if prepared.RetryErr != nil {
		if a.job.Attempt >= a.job.MaxAttempts {
			return a.escalateAndCancel(ctx, prepared.RetryErr)
		}
		if err := a.markPrepareRetry(ctx, prepared.RetryErr); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{}, prepared.RetryErr
	}
	if !prepared.Eligible {
		return a.escalateAndCancel(ctx, payenqueue.ErrReconciliationRequired)
	}
	attemptID := uuid.NewV7()
	outbound, err := a.w.Provider.PrepareCharge(provider.ChargeRequest{
		PaymentID:     a.payment.ID,
		ReservationID: a.payment.ReservationID,
		AmountMinor:   a.payment.AmountMinor,
		Currency:      a.payment.Currency,
		PaymentToken:  prepared.PaymentToken,
		AttemptID:     attemptID.String(),
	})
	var zeroHash [sha256.Size]byte
	if err != nil || outbound.Send == nil || outbound.RequestSHA256 == zeroHash ||
		len(a.row.SavedHash) != sha256.Size || !bytes.Equal(a.row.SavedHash, outbound.RequestSHA256[:]) {
		return a.escalateConflict(ctx, payenqueue.ErrConflict)
	}
	windowDeadline := a.uncertainAt.Add(a.caps.IdempotencyWindow)
	tag, err := a.tx.Exec(ctx, `WITH decision AS (SELECT clock_timestamp() AS now)
		UPDATE app.payments p
		SET status = 'dispatching',
			active_attempt_id = $2,
			dispatch_count = p.dispatch_count + 1,
			last_dispatched_at = decision.now,
			uncertain_since = COALESCE(p.uncertain_since, $3),
			not_found_since = NULL,
			last_error_code = NULL,
			river_job_id = $4
		FROM decision
		WHERE p.payment_id = $1
			AND decision.now < p.pay_by
			AND decision.now < $5`,
		a.paymentID, attemptID, *a.uncertainAt, a.job.ID, windowDeadline)
	if err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	if tag.RowsAffected() == 0 {
		return a.escalateAndCancel(ctx, payenqueue.ErrReconciliationRequired)
	}
	if err := postgres.Commit(ctx, a.tx); err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	return claimResult{mode: modeCharge, paymentID: a.paymentID, attemptID: attemptID, payment: a.payment, send: outbound.Send}, nil
}

func (a *attemptTx) preparePayment(ctx context.Context) (Prepared, error) {
	if a.w.PrepareTx == nil {
		if a.payment.PaymentToken == "" {
			return DeclineBeforeSend("payment_token_missing"), nil
		}
		return Ready(a.payment.PaymentToken), nil
	}
	prepCtx, cancel := context.WithTimeout(ctx, a.w.prepareTimeout())
	defer cancel()
	prepared, err := a.w.PrepareTx(prepCtx, a.tx, a.payment)
	if err != nil {
		return Prepared{}, err
	}
	if prepared.RetryErr != nil {
		return Prepared{RetryErr: safePrepareRetryError(prepared.RetryErr)}, nil
	}
	if prepared.Eligible && prepared.PaymentToken == "" {
		prepared.PaymentToken = a.payment.PaymentToken
	}
	return prepared, nil
}

func (w *Worker) finishCharge(ctx context.Context, job *river.Job[payenqueue.Args], claim claimResult, res provider.ChargeResult, sendErr error) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()

	tx, err := w.Pool.BeginTx(persistCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return payenqueue.ErrUnconfirmed
	}
	defer func() { _ = postgres.Rollback(persistCtx, tx) }()

	var hadUncertain bool
	err = tx.QueryRow(persistCtx, `SELECT uncertain_since IS NOT NULL FROM app.payments
		WHERE payment_id = $1 AND active_attempt_id = $2 FOR UPDATE`,
		claim.paymentID, claim.attemptID).Scan(&hadUncertain)
	if err != nil {
		return payenqueue.ErrUnconfirmed
	}

	a := attemptTx{
		w:            w,
		tx:           tx,
		job:          job,
		paymentID:    claim.paymentID,
		attemptID:    claim.attemptID,
		payment:      claim.payment,
		hadUncertain: hadUncertain,
		fallbackErr:  payenqueue.ErrUnconfirmed,
	}
	if sendErr == nil {
		handled, outcomeErr := a.finishProviderReply(persistCtx, res, EvidenceProviderDirect)
		if handled {
			return outcomeErr
		}
		sendErr = outcomeErr
	}
	return a.finishChargeError(persistCtx, sendErr)
}

func (w *Worker) finishInquiry(ctx context.Context, job *river.Job[payenqueue.Args], claim claimResult, res provider.InquiryResult, inqErr error) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()

	tx, err := w.Pool.BeginTx(persistCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return payenqueue.ErrProviderUnavailable
	}
	defer func() { _ = postgres.Rollback(persistCtx, tx) }()

	var existingChargeID string
	err = tx.QueryRow(persistCtx, `SELECT COALESCE(provider_charge_id, '') FROM app.payments
		WHERE payment_id = $1 AND active_attempt_id = $2 FOR UPDATE`,
		claim.paymentID, claim.attemptID).Scan(&existingChargeID)
	if err != nil {
		return payenqueue.ErrProviderUnavailable
	}

	a := attemptTx{
		w:                w,
		tx:               tx,
		job:              job,
		paymentID:        claim.paymentID,
		attemptID:        claim.attemptID,
		payment:          claim.payment,
		existingChargeID: existingChargeID,
		fallbackErr:      payenqueue.ErrProviderUnavailable,
	}
	if inqErr == nil {
		if !res.Found {
			return a.finishInquiryNotFound(persistCtx)
		}
		handled, outcomeErr := a.finishProviderReply(persistCtx, res.Charge, EvidenceProviderInquiry)
		if handled {
			return outcomeErr
		}
		inqErr = outcomeErr
	}
	return a.finishInquiryError(persistCtx, inqErr)
}

func (a *attemptTx) finishProviderReply(ctx context.Context, charge provider.ChargeResult, evidenceSource string) (bool, error) {
	if err := validateChargeMatch(a.payment, charge); err != nil {
		return true, a.reconcileConflict(ctx, payenqueue.ErrConflict)
	}
	if a.existingChargeID != "" && a.existingChargeID != charge.ProviderChargeID {
		return true, a.reconcileConflict(ctx, payenqueue.ErrConflict)
	}
	switch charge.Status {
	case provider.StatusSucceeded:
		return true, a.finalizeAttemptTx(ctx, settlementSpec{
			status:           provider.StatusSucceeded,
			providerName:     charge.ProviderName,
			providerChargeID: charge.ProviderChargeID,
			evidenceSource:   evidenceSource,
			replayed:         charge.Replayed,
		})
	case provider.StatusDeclined:
		if strings.TrimSpace(charge.DeclineCode) == "" {
			return false, &provider.Error{Kind: provider.OutcomeInvalidReply, Code: payenqueue.ErrInvalidReply}
		}
		return true, a.finalizeAttemptTx(ctx, settlementSpec{
			status:           provider.StatusDeclined,
			providerName:     charge.ProviderName,
			providerChargeID: charge.ProviderChargeID,
			declineCode:      charge.DeclineCode,
			evidenceSource:   evidenceSource,
			replayed:         charge.Replayed,
		})
	case provider.StatusProcessing:
		return true, a.markProcessingTx(ctx, charge, evidenceSource)
	default:
		return false, &provider.Error{Kind: provider.OutcomeInvalidReply, Code: payenqueue.ErrInvalidReply}
	}
}

func (a *attemptTx) markProcessingTx(ctx context.Context, charge provider.ChargeResult, evidenceSource string) error {
	var replayedArg *bool
	if evidenceSource == EvidenceProviderDirect {
		replayedArg = new(charge.Replayed)
	}
	if a.job.Attempt >= a.job.MaxAttempts {
		return a.commitStatusUpdate(ctx, `UPDATE app.payments
			SET status = 'needs_reconciliation',
				payment_token = NULL,
				active_attempt_id = NULL,
				provider_name = $2,
				provider_charge_id = $3,
				provider_replayed = COALESCE($4::boolean, provider_replayed),
				uncertain_since = COALESCE(uncertain_since, last_dispatched_at, clock_timestamp()),
				last_error_code = $5,
				finalized_at = clock_timestamp()
			WHERE payment_id = $1 AND active_attempt_id = $6`,
			river.JobCancel(payenqueue.ErrReconciliationRequired),
			a.paymentID, charge.ProviderName, charge.ProviderChargeID, replayedArg, payenqueue.ErrProcessing.Error(), a.attemptID)
	}
	return a.commitStatusUpdate(ctx, `UPDATE app.payments
		SET status = 'processing',
			payment_token = NULL,
			active_attempt_id = NULL,
			provider_name = $2,
			provider_charge_id = $3,
			provider_replayed = COALESCE($4::boolean, provider_replayed),
			last_error_code = NULL
		WHERE payment_id = $1 AND active_attempt_id = $5`,
		payenqueue.ErrProcessing,
		a.paymentID, charge.ProviderName, charge.ProviderChargeID, replayedArg, a.attemptID)
}

func (a *attemptTx) finishChargeError(ctx context.Context, sendErr error) error {
	kind, code := classifyProviderError(sendErr)
	switch kind {
	case provider.OutcomeRejectedPermanent:
		if a.hadUncertain {
			return a.reconcileAndCancel(ctx, payenqueue.ErrReconciliationRequired)
		}
		return a.finalizeAttemptTx(ctx, settlementSpec{
			status:         provider.StatusDeclined,
			declineCode:    code.Error(),
			evidenceSource: EvidencePreSendRejected,
		})
	case provider.OutcomeConflict:
		return a.reconcileConflict(ctx, code)
	case provider.OutcomeRetryableConfig, provider.OutcomeRateLimited, provider.OutcomeUnavailablePreSend:
		if a.hadUncertain && a.job.Attempt >= a.job.MaxAttempts {
			return a.reconcileAndCancel(ctx, code)
		}
		return a.commitStatusUpdate(ctx, `UPDATE app.payments
			SET status = CASE WHEN uncertain_since IS NOT NULL THEN 'uncertain' ELSE 'retryable' END,
				active_attempt_id = NULL,
				last_error_code = $2
			WHERE payment_id = $1 AND active_attempt_id = $3`,
			code, a.paymentID, code.Error(), a.attemptID)
	default:
		if !a.w.Provider.Capabilities().LookupByReference || a.job.Attempt >= a.job.MaxAttempts {
			return a.reconcileAndCancel(ctx, code)
		}
		return a.commitStatusUpdate(ctx, `UPDATE app.payments
			SET status = 'uncertain',
				active_attempt_id = NULL,
				uncertain_since = COALESCE(uncertain_since, last_dispatched_at, clock_timestamp()),
				last_error_code = $2
			WHERE payment_id = $1 AND active_attempt_id = $3`,
			code, a.paymentID, code.Error(), a.attemptID)
	}
}

func (a *attemptTx) finishInquiryNotFound(ctx context.Context) error {
	if a.existingChargeID != "" {
		return a.reconcileConflict(ctx, payenqueue.ErrConflict)
	}
	if a.job.Attempt >= a.job.MaxAttempts {
		return a.reconcileAndCancel(ctx, payenqueue.ErrNotFound)
	}
	return a.commitStatusUpdate(ctx, `UPDATE app.payments
		SET status = 'uncertain',
			active_attempt_id = NULL,
			uncertain_since = COALESCE(uncertain_since, last_dispatched_at, clock_timestamp()),
			not_found_since = COALESCE(not_found_since, last_inquired_at, clock_timestamp()),
			last_error_code = $2
		WHERE payment_id = $1 AND active_attempt_id = $3`,
		payenqueue.ErrNotFound, a.paymentID, payenqueue.ErrNotFound.Error(), a.attemptID)
}

func (a *attemptTx) finishInquiryError(ctx context.Context, inqErr error) error {
	kind, code := classifyProviderError(inqErr)
	if kind == provider.OutcomeConflict {
		return a.reconcileConflict(ctx, code)
	}
	if a.job.Attempt >= a.job.MaxAttempts {
		return a.reconcileAndCancel(ctx, code)
	}
	nextStatus := "uncertain"
	if a.existingChargeID != "" {
		nextStatus = "processing"
	}
	return a.commitStatusUpdate(ctx, `UPDATE app.payments
		SET status = $2,
			active_attempt_id = NULL,
			uncertain_since = CASE WHEN $2 = 'uncertain' THEN COALESCE(uncertain_since, last_dispatched_at, clock_timestamp()) ELSE uncertain_since END,
			last_error_code = $3
		WHERE payment_id = $1 AND active_attempt_id = $4`,
		code, a.paymentID, nextStatus, code.Error(), a.attemptID)
}

func (a *attemptTx) reconcileAndCancel(ctx context.Context, recorded error) error {
	return a.commitReconciliation(ctx, recorded, payenqueue.ErrReconciliationRequired)
}

func (a *attemptTx) reconcileConflict(ctx context.Context, code error) error {
	return a.commitReconciliation(ctx, code, code)
}

func (a *attemptTx) commitReconciliation(ctx context.Context, recorded, cancel error) error {
	return a.commitStatusUpdate(ctx, `UPDATE app.payments
		SET status = 'needs_reconciliation',
			active_attempt_id = NULL,
			uncertain_since = COALESCE(uncertain_since, last_dispatched_at, clock_timestamp()),
			last_error_code = $2,
			finalized_at = clock_timestamp()
		WHERE payment_id = $1 AND active_attempt_id = $3`,
		river.JobCancel(cancel), a.paymentID, recorded.Error(), a.attemptID)
}

func (a *attemptTx) commitStatusUpdate(ctx context.Context, query string, resultErr error, args ...any) error {
	tag, err := a.tx.Exec(ctx, query, args...)
	if err != nil || tag.RowsAffected() != 1 {
		return a.fallbackErr
	}
	if err := postgres.Commit(ctx, a.tx); err != nil {
		return a.fallbackErr
	}
	return resultErr
}

func (a *attemptTx) finalizeAttemptTx(ctx context.Context, spec settlementSpec) error {
	eventID := uuid.NewV7()
	var (
		resolvedProvName   string
		resolvedProvCharge string
		decidedAt          time.Time
	)
	err := a.tx.QueryRow(ctx, `UPDATE app.payments
		SET status = $2,
			payment_token = NULL,
			active_attempt_id = NULL,
			provider_name = COALESCE(NULLIF($3::text, ''), provider_name),
			provider_charge_id = COALESCE(NULLIF($4::text, ''), provider_charge_id),
			provider_replayed = COALESCE(provider_replayed, $5),
			decline_code = NULLIF($6::text, ''),
			evidence_source = $7,
			outcome_event_id = $8,
			last_error_code = NULL,
			finalized_at = clock_timestamp()
		WHERE payment_id = $1 AND active_attempt_id = $9
		RETURNING COALESCE(provider_name, ''), COALESCE(provider_charge_id, ''), finalized_at`,
		a.paymentID, string(spec.status), spec.providerName, spec.providerChargeID,
		spec.replayed, spec.declineCode, spec.evidenceSource, eventID, a.attemptID,
	).Scan(&resolvedProvName, &resolvedProvCharge, &decidedAt)
	if err != nil {
		return payenqueue.ErrUnconfirmed
	}
	if a.w.OnSettledTx != nil {
		if err := a.w.OnSettledTx(ctx, a.tx, Outcome{
			EventID:          eventID.String(),
			TenantID:         a.payment.TenantID,
			PaymentID:        a.payment.ID,
			ReservationID:    a.payment.ReservationID,
			OrderID:          a.payment.OrderID,
			Status:           spec.status,
			ProviderName:     resolvedProvName,
			ProviderChargeID: resolvedProvCharge,
			DeclineCode:      spec.declineCode,
			EvidenceSource:   spec.evidenceSource,
			DecidedAt:        decidedAt.UTC(),
		}); err != nil {
			return payenqueue.ErrUnconfirmed
		}
	}
	done, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, a.tx, a.job)
	if err != nil || done.State != rivertype.JobStateCompleted {
		return payenqueue.ErrUnconfirmed
	}
	if err := postgres.Commit(ctx, a.tx); err != nil {
		if errors.Is(err, postgres.ErrCommitUnknown) && a.w.confirmFinalized(ctx, a.job.ID, a.paymentID, string(spec.status)) {
			return nil
		}
		return payenqueue.ErrUnconfirmed
	}
	return nil
}

func (a *attemptTx) declinePreSendAndComplete(ctx context.Context, declineCode string) error {
	eventID := uuid.NewV7()
	var decidedAt time.Time
	err := a.tx.QueryRow(ctx, `UPDATE app.payments
		SET status = 'declined',
			payment_token = NULL,
			active_attempt_id = NULL,
			decline_code = $2,
			evidence_source = $3,
			outcome_event_id = $4,
			last_error_code = NULL,
			river_job_id = $5,
			finalized_at = clock_timestamp()
		WHERE payment_id = $1
		RETURNING finalized_at`,
		a.paymentID, declineCode, EvidencePreSendRejected, eventID, a.job.ID).Scan(&decidedAt)
	if err != nil {
		return err
	}
	if a.w.OnSettledTx != nil {
		if err := a.w.OnSettledTx(ctx, a.tx, Outcome{
			EventID:        eventID.String(),
			TenantID:       a.payment.TenantID,
			PaymentID:      a.payment.ID,
			ReservationID:  a.payment.ReservationID,
			OrderID:        a.payment.OrderID,
			Status:         provider.StatusDeclined,
			DeclineCode:    declineCode,
			EvidenceSource: EvidencePreSendRejected,
			DecidedAt:      decidedAt.UTC(),
		}); err != nil {
			return err
		}
	}
	return a.completeAndCommit(ctx)
}

func (w *Worker) confirmFinalized(ctx context.Context, jobID int64, paymentID uuid.UUID, wantStatus string) bool {
	confirm, cancel := context.WithTimeout(context.WithoutCancel(ctx), 250*time.Millisecond)
	defer cancel()
	var ok bool
	err := w.Pool.QueryRow(confirm, `SELECT EXISTS (
		SELECT FROM app.river_job j, app.payments p
		WHERE j.id = $1 AND j.state = 'completed'
			AND p.payment_id = $2 AND p.status = $3
	)`, jobID, paymentID, wantStatus).Scan(&ok)
	return err == nil && ok
}

func EffectiveScope(caps provider.Capabilities) string {
	return cmp.Or(caps.DedupeScope, caps.ProviderName, "provider")
}

func validateChargeMatch(p Payment, res provider.ChargeResult) error {
	if res.ProviderName == "" || res.ProviderChargeID == "" ||
		res.MerchantRef != p.ID || res.AmountMinor != p.AmountMinor || res.Currency != p.Currency {
		return payenqueue.ErrConflict
	}
	return nil
}

func classifyProviderError(err error) (provider.OutcomeKind, error) {
	if pe, ok := errors.AsType[*provider.Error](err); ok && pe != nil && pe.Code != nil {
		return pe.Kind, pe.Code
	}
	return provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed
}

func safePrepareRetryError(err error) error {
	if errors.Is(err, payenqueue.ErrSourceUnavailable) {
		return payenqueue.ErrSourceUnavailable
	}
	return payenqueue.ErrProviderUnavailable
}

func preSendError(ctx context.Context, err error) error {
	if errors.Is(err, context.Canceled) && ctx.Err() == context.Canceled {
		return context.Canceled
	}
	return err
}

func (a *attemptTx) completeAndCommit(ctx context.Context) error {
	done, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, a.tx, a.job)
	if err != nil {
		return err
	}
	if done.State != rivertype.JobStateCompleted {
		return errors.New("payment job completion rejected")
	}
	return postgres.Commit(ctx, a.tx)
}

func (a *attemptTx) escalateAndCancel(ctx context.Context, recorded error) (claimResult, error) {
	return a.escalateBeforeAttempt(ctx, recorded, payenqueue.ErrReconciliationRequired)
}

func (a *attemptTx) escalateConflict(ctx context.Context, code error) (claimResult, error) {
	return a.escalateBeforeAttempt(ctx, code, code)
}

func (a *attemptTx) escalateBeforeAttempt(ctx context.Context, recorded, cancel error) (claimResult, error) {
	uncertainSince := a.row.DBNow
	if a.uncertainAt != nil {
		uncertainSince = *a.uncertainAt
	}
	_, err := a.tx.Exec(ctx, `UPDATE app.payments
		SET status = 'needs_reconciliation',
			active_attempt_id = NULL,
			uncertain_since = COALESCE(uncertain_since, $2),
			last_error_code = $3,
			river_job_id = $4,
			finalized_at = clock_timestamp()
		WHERE payment_id = $1`, a.paymentID, uncertainSince, recorded.Error(), a.job.ID)
	if err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	if err := postgres.Commit(ctx, a.tx); err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	return claimResult{}, river.JobCancel(cancel)
}

func (a *attemptTx) markPrepareRetry(ctx context.Context, code error) error {
	_, err := a.tx.Exec(ctx, `UPDATE app.payments
		SET status = CASE WHEN $2::timestamptz IS NOT NULL THEN 'uncertain' ELSE 'retryable' END,
			active_attempt_id = NULL,
			uncertain_since = COALESCE(uncertain_since, $2::timestamptz),
			last_error_code = $3,
			river_job_id = $4
		WHERE payment_id = $1`, a.paymentID, a.uncertainAt, code.Error(), a.job.ID)
	if err != nil {
		return err
	}
	return postgres.Commit(ctx, a.tx)
}

func startAttempt(ctx context.Context, rawMetadata []byte, retry bool) (context.Context, trace.Span) {
	if active := trace.SpanContextFromContext(ctx); active.IsValid() && !active.IsRemote() {
		return otel.Tracer("payments").Start(ctx, "payment.settle") //nolint:spancheck // caller ends returned span
	}
	var meta struct {
		Traceparent string `json:"traceparent"`
	}
	_ = json.Unmarshal(rawMetadata, &meta)
	return correlation.StartAttempt(ctx, correlation.Attempt{
		Scope:  "payments",
		Name:   "payment.settle",
		Parent: meta.Traceparent,
		Retry:  retry,
	})
}
