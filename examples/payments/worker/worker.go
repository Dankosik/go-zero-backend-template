package payworker

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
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
)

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
		return w.finishCharge(ctx, job, paymentID, claim.attemptID, claim.payment, res, sendErr)
	case modeInquire:
		res, inqErr := w.Provider.Inquire(callCtx, paymentID.String(), claim.providerChargeID)
		return w.finishInquiry(ctx, job, paymentID, claim.attemptID, claim.payment, res, inqErr)
	default:
		return payenqueue.ErrUnconfirmed
	}
}

func uncertainState(status string, firstDispatched, lastDispatched, uncertainSince *time.Time, dbNow time.Time) (bool, time.Time) {
	hadUncertain := status == "dispatching" || status == "reconciling" || status == "uncertain" || uncertainSince != nil
	if !hadUncertain {
		return false, time.Time{}
	}
	return true, *cmp.Or(uncertainSince, lastDispatched, firstDispatched, &dbNow)
}

type lockedPayment struct {
	paymentID        string
	TenantID         string     `db:"tenant_id"`
	PrincipalID      string     `db:"principal_id"`
	ReservationID    string     `db:"reservation_id"`
	OrderID          *string    `db:"order_id"`
	AmountMinor      int64      `db:"amount_minor"`
	Currency         string     `db:"currency"`
	PaymentToken     *string    `db:"payment_token"`
	PayBy            time.Time  `db:"pay_by"`
	Status           string     `db:"status"`
	SavedScope       *string    `db:"dedupe_scope"`
	SavedHash        []byte     `db:"request_sha256"`
	DispatchCount    int64      `db:"dispatch_count"`
	InquiryCount     int64      `db:"inquiry_count"`
	FirstDispatched  *time.Time `db:"first_dispatched_at"`
	LastDispatched   *time.Time `db:"last_dispatched_at"`
	LastInquired     *time.Time `db:"last_inquired_at"`
	UncertainSince   *time.Time `db:"uncertain_since"`
	NotFoundSince    *time.Time `db:"not_found_since"`
	ProviderChargeID *string    `db:"provider_charge_id"`
	LastErrorCode    *string    `db:"last_error_code"`
	DBNow            time.Time  `db:"db_now"`
}

func (r lockedPayment) payment() Payment {
	p := Payment{
		ID:            r.paymentID,
		TenantID:      r.TenantID,
		PrincipalID:   r.PrincipalID,
		ReservationID: r.ReservationID,
		AmountMinor:   r.AmountMinor,
		Currency:      r.Currency,
		PayBy:         r.PayBy,
	}
	if r.OrderID != nil {
		p.OrderID = *r.OrderID
	}
	if r.PaymentToken != nil {
		p.PaymentToken = *r.PaymentToken
	}
	return p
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
	if res, handled, err := handleTerminalPayment(ctx, tx, job, row.Status); handled {
		return res, err
	}

	caps := w.Provider.Capabilities()
	hadUncertain, effectiveUncertain := uncertainState(row.Status, row.FirstDispatched, row.LastDispatched, row.UncertainSince, row.DBNow)

	if row.ProviderChargeID != nil && *row.ProviderChargeID != "" {
		return beginKnownChargeInquiryTx(ctx, tx, job, paymentID, row, caps, hadUncertain, effectiveUncertain)
	}
	if hadUncertain {
		return w.beginUncertainPaymentTx(ctx, tx, job, paymentID, row, caps, effectiveUncertain)
	}
	return w.beginFreshPaymentTx(ctx, tx, job, paymentID, row, caps)
}

func lockPaymentForAttempt(ctx context.Context, tx pgx.Tx, paymentID uuid.UUID) (lockedPayment, error) {
	rows, err := tx.Query(ctx, `SELECT tenant_id::text, principal_id::text, reservation_id::text, order_id::text,
			amount_minor, currency, payment_token, pay_by, status, dedupe_scope, request_sha256,
			dispatch_count, inquiry_count, first_dispatched_at, last_dispatched_at, last_inquired_at,
			uncertain_since, not_found_since, provider_charge_id, last_error_code, clock_timestamp() AS db_now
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

func handleTerminalPayment(ctx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], status string) (claimResult, bool, error) {
	switch status {
	case "succeeded", "declined":
		if err := completeAndCommit(ctx, tx, job); err != nil {
			return claimResult{}, true, preSendError(ctx, err)
		}
		return claimResult{mode: modeDone}, true, nil
	case "needs_reconciliation":
		return claimResult{}, true, river.JobCancel(payenqueue.ErrReconciliationRequired)
	default:
		return claimResult{}, false, nil
	}
}

func beginKnownChargeInquiryTx(ctx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID uuid.UUID, row lockedPayment, caps provider.Capabilities, hadUncertain bool, effectiveUncertain time.Time) (claimResult, error) {
	if row.SavedScope != nil && *row.SavedScope != "" && *row.SavedScope != EffectiveScope(caps) {
		if err := markNeedsReconciliation(ctx, tx, paymentID, job.ID, effectiveUncertainOr(effectiveUncertain, row.DBNow), payenqueue.ErrReconciliationRequired); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{}, river.JobCancel(payenqueue.ErrReconciliationRequired)
	}
	attemptID := uuid.NewV7()
	var uncertainArg *time.Time
	if hadUncertain {
		uncertainArg = &effectiveUncertain
	}
	if _, err := tx.Exec(ctx, `UPDATE app.payments
		SET status = 'reconciling',
			active_attempt_id = $2,
			inquiry_count = inquiry_count + 1,
			last_inquired_at = clock_timestamp(),
			uncertain_since = COALESCE(uncertain_since, $3::timestamptz),
			last_error_code = NULL,
			river_job_id = $4
		WHERE payment_id = $1`, paymentID, attemptID, uncertainArg, job.ID); err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	return claimResult{
		mode:             modeInquire,
		attemptID:        attemptID,
		payment:          row.payment(),
		providerChargeID: *row.ProviderChargeID,
	}, nil
}

func (w *Worker) beginUncertainPaymentTx(ctx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID uuid.UUID, row lockedPayment, caps provider.Capabilities, effectiveUncertain time.Time) (claimResult, error) {
	if row.SavedScope == nil || *row.SavedScope == "" || caps.DedupeScope == "" || *row.SavedScope != caps.DedupeScope || !caps.LookupByReference {
		if err := markNeedsReconciliation(ctx, tx, paymentID, job.ID, effectiveUncertain, payenqueue.ErrReconciliationRequired); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{}, river.JobCancel(payenqueue.ErrReconciliationRequired)
	}
	postLagConfirmed := row.Status == "uncertain" &&
		row.NotFoundSince != nil &&
		row.DBNow.Sub(*row.NotFoundSince) >= caps.LookupLagGrace &&
		row.LastInquired != nil &&
		row.LastInquired.Sub(*row.NotFoundSince) >= caps.LookupLagGrace &&
		row.LastErrorCode != nil &&
		*row.LastErrorCode == payenqueue.ErrNotFound.Error()
	if !postLagConfirmed {
		return w.startInquiryTx(ctx, tx, job, paymentID, row.payment(), effectiveUncertain)
	}
	replayEligible := caps.IdempotencyWindow > 0 &&
		row.DBNow.Sub(effectiveUncertain) < caps.IdempotencyWindow &&
		row.DBNow.Before(row.PayBy) &&
		row.DispatchCount < w.maxDispatchAttempts()
	if !replayEligible {
		if err := markNeedsReconciliation(ctx, tx, paymentID, job.ID, effectiveUncertain, payenqueue.ErrReconciliationRequired); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{}, river.JobCancel(payenqueue.ErrReconciliationRequired)
	}
	settleElapsed := row.LastDispatched == nil || row.DBNow.Sub(*row.LastDispatched) >= w.dispatchSettleWait()
	if !settleElapsed {
		if job.Attempt >= job.MaxAttempts {
			if err := markNeedsReconciliation(ctx, tx, paymentID, job.ID, effectiveUncertain, payenqueue.ErrReconciliationRequired); err != nil {
				return claimResult{}, preSendError(ctx, err)
			}
			return claimResult{}, river.JobCancel(payenqueue.ErrReconciliationRequired)
		}
		return claimResult{}, payenqueue.ErrInFlight
	}
	return w.startGuardedPostTx(ctx, tx, job, paymentID, row.payment(), row.SavedHash, effectiveUncertain, caps)
}

func (w *Worker) beginFreshPaymentTx(ctx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID uuid.UUID, row lockedPayment, caps provider.Capabilities) (claimResult, error) {
	p := row.payment()
	if !row.DBNow.Before(p.PayBy) {
		if err := w.declinePreSendAndComplete(ctx, tx, job, paymentID, p, "expired_before_dispatch"); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{mode: modeDone}, nil
	}
	prepared, prepErr := w.preparePayment(ctx, tx, p)
	if prepErr != nil {
		return claimResult{}, preSendError(ctx, prepErr)
	}
	if prepared.RetryErr != nil {
		if err := markPrepareRetry(ctx, tx, paymentID, job.ID, false, nil, prepared.RetryErr); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{}, prepared.RetryErr
	}
	if !prepared.Eligible {
		code := cmp.Or(strings.TrimSpace(prepared.DeclineCode), "ineligible_before_dispatch")
		if err := w.declinePreSendAndComplete(ctx, tx, job, paymentID, p, code); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{mode: modeDone}, nil
	}

	attemptID := uuid.NewV7()
	outbound, err := w.Provider.PrepareCharge(provider.ChargeRequest{
		PaymentID:     p.ID,
		ReservationID: p.ReservationID,
		AmountMinor:   p.AmountMinor,
		Currency:      p.Currency,
		PaymentToken:  prepared.PaymentToken,
		AttemptID:     attemptID.String(),
	})
	var zeroHash [sha256.Size]byte
	if err != nil || outbound.Send == nil || outbound.RequestSHA256 == zeroHash {
		if err := w.declinePreSendAndComplete(ctx, tx, job, paymentID, p, "invalid_payment_request"); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{mode: modeDone}, nil
	}

	scopeArg := EffectiveScope(caps)
	tag, err := tx.Exec(ctx, `WITH decision AS (SELECT clock_timestamp() AS now)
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
		paymentID, scopeArg, outbound.RequestSHA256[:], attemptID, job.ID)
	if err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	if tag.RowsAffected() == 0 {
		if err := w.declinePreSendAndComplete(ctx, tx, job, paymentID, p, "expired_before_dispatch"); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{mode: modeDone}, nil
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	return claimResult{mode: modeCharge, attemptID: attemptID, payment: p, send: outbound.Send}, nil
}

func (*Worker) startInquiryTx(ctx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID uuid.UUID, p Payment, effectiveUncertain time.Time) (claimResult, error) {
	attemptID := uuid.NewV7()
	if _, err := tx.Exec(ctx, `UPDATE app.payments
		SET status = 'reconciling',
			active_attempt_id = $2,
			inquiry_count = inquiry_count + 1,
			last_inquired_at = clock_timestamp(),
			uncertain_since = COALESCE(uncertain_since, $3),
			last_error_code = NULL,
			river_job_id = $4
		WHERE payment_id = $1`, paymentID, attemptID, effectiveUncertain, job.ID); err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	return claimResult{mode: modeInquire, attemptID: attemptID, payment: p}, nil
}

func (w *Worker) startGuardedPostTx(ctx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID uuid.UUID, p Payment, savedHash []byte, effectiveUncertain time.Time, caps provider.Capabilities) (claimResult, error) {
	prepared, prepErr := w.preparePayment(ctx, tx, p)
	if prepErr != nil {
		return claimResult{}, preSendError(ctx, prepErr)
	}
	if prepared.RetryErr != nil {
		if job.Attempt >= job.MaxAttempts {
			if err := markNeedsReconciliation(ctx, tx, paymentID, job.ID, effectiveUncertain, prepared.RetryErr); err != nil {
				return claimResult{}, preSendError(ctx, err)
			}
			return claimResult{}, river.JobCancel(payenqueue.ErrReconciliationRequired)
		}
		if err := markPrepareRetry(ctx, tx, paymentID, job.ID, true, &effectiveUncertain, prepared.RetryErr); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{}, prepared.RetryErr
	}
	if !prepared.Eligible {
		if err := markNeedsReconciliation(ctx, tx, paymentID, job.ID, effectiveUncertain, payenqueue.ErrReconciliationRequired); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{}, river.JobCancel(payenqueue.ErrReconciliationRequired)
	}
	attemptID := uuid.NewV7()
	outbound, err := w.Provider.PrepareCharge(provider.ChargeRequest{
		PaymentID:     p.ID,
		ReservationID: p.ReservationID,
		AmountMinor:   p.AmountMinor,
		Currency:      p.Currency,
		PaymentToken:  prepared.PaymentToken,
		AttemptID:     attemptID.String(),
	})
	var zeroHash [sha256.Size]byte
	if err != nil || outbound.Send == nil || outbound.RequestSHA256 == zeroHash ||
		len(savedHash) != sha256.Size || !bytes.Equal(savedHash, outbound.RequestSHA256[:]) {
		if err := markNeedsReconciliation(ctx, tx, paymentID, job.ID, effectiveUncertain, payenqueue.ErrConflict); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{}, river.JobCancel(payenqueue.ErrConflict)
	}
	windowDeadline := effectiveUncertain.Add(caps.IdempotencyWindow)
	tag, err := tx.Exec(ctx, `WITH decision AS (SELECT clock_timestamp() AS now)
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
		paymentID, attemptID, effectiveUncertain, job.ID, windowDeadline)
	if err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	if tag.RowsAffected() == 0 {
		if err := markNeedsReconciliation(ctx, tx, paymentID, job.ID, effectiveUncertain, payenqueue.ErrReconciliationRequired); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{}, river.JobCancel(payenqueue.ErrReconciliationRequired)
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	return claimResult{mode: modeCharge, attemptID: attemptID, payment: p, send: outbound.Send}, nil
}

func (w *Worker) preparePayment(ctx context.Context, tx pgx.Tx, p Payment) (Prepared, error) {
	if w.PrepareTx == nil {
		if p.PaymentToken == "" {
			return DeclineBeforeSend("payment_token_missing"), nil
		}
		return Ready(p.PaymentToken), nil
	}
	prepCtx, cancel := context.WithTimeout(ctx, w.prepareTimeout())
	defer cancel()
	prepared, err := w.PrepareTx(prepCtx, tx, p)
	if err != nil {
		return Prepared{}, err
	}
	if prepared.RetryErr != nil {
		return Prepared{RetryErr: safePrepareRetryError(prepared.RetryErr)}, nil
	}
	if prepared.Eligible && prepared.PaymentToken == "" {
		prepared.PaymentToken = p.PaymentToken
	}
	return prepared, nil
}

func (w *Worker) finishCharge(ctx context.Context, job *river.Job[payenqueue.Args], paymentID, attemptID uuid.UUID, p Payment, res provider.ChargeResult, sendErr error) error {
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
		paymentID, attemptID).Scan(&hadUncertain)
	if err != nil {
		return payenqueue.ErrUnconfirmed
	}

	if sendErr == nil {
		handled, outcomeErr := w.finishChargeReply(persistCtx, tx, job, paymentID, attemptID, p, res)
		if handled {
			return outcomeErr
		}
		sendErr = outcomeErr
	}
	return w.finishChargeError(persistCtx, tx, job, paymentID, attemptID, p, hadUncertain, sendErr)
}

func (w *Worker) finishChargeReply(persistCtx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID, attemptID uuid.UUID, p Payment, res provider.ChargeResult) (bool, error) {
	if err := validateChargeMatch(p, res); err != nil {
		if err := markNeedsReconciliationActive(persistCtx, tx, paymentID, attemptID, payenqueue.ErrConflict); err != nil {
			return true, payenqueue.ErrUnconfirmed
		}
		return true, river.JobCancel(payenqueue.ErrConflict)
	}
	switch res.Status {
	case provider.StatusSucceeded:
		return true, w.finalizeSucceededTx(persistCtx, tx, job, paymentID, attemptID, p, res, EvidenceProviderDirect)
	case provider.StatusDeclined:
		if strings.TrimSpace(res.DeclineCode) != "" {
			return true, w.finalizeDeclinedTx(persistCtx, tx, job, paymentID, attemptID, p, declineSpec{
				providerName:     res.ProviderName,
				providerChargeID: res.ProviderChargeID,
				declineCode:      res.DeclineCode,
				evidenceSource:   EvidenceProviderDirect,
				replayed:         res.Replayed,
			})
		}
		return false, &provider.Error{Kind: provider.OutcomeInvalidReply, Code: payenqueue.ErrInvalidReply}
	case provider.StatusProcessing:
		return true, markChargeProcessingTx(persistCtx, tx, job, paymentID, attemptID, res)
	default:
		return false, &provider.Error{Kind: provider.OutcomeInvalidReply, Code: payenqueue.ErrInvalidReply}
	}
}

func markChargeProcessingTx(persistCtx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID, attemptID uuid.UUID, res provider.ChargeResult) error {
	if _, err := tx.Exec(persistCtx, `UPDATE app.payments
		SET status = 'processing',
			payment_token = NULL,
			active_attempt_id = NULL,
			provider_name = $2,
			provider_charge_id = $3,
			provider_replayed = $4,
			last_error_code = NULL
		WHERE payment_id = $1 AND active_attempt_id = $5`,
		paymentID, res.ProviderName, res.ProviderChargeID, res.Replayed, attemptID); err != nil {
		return payenqueue.ErrUnconfirmed
	}
	if job.Attempt >= job.MaxAttempts {
		if err := markNeedsReconciliationAfterProcessing(persistCtx, tx, paymentID, payenqueue.ErrProcessing); err != nil {
			return payenqueue.ErrUnconfirmed
		}
		return river.JobCancel(payenqueue.ErrReconciliationRequired)
	}
	if err := postgres.Commit(persistCtx, tx); err != nil {
		return payenqueue.ErrUnconfirmed
	}
	return payenqueue.ErrProcessing
}

func (w *Worker) finishChargeError(persistCtx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID, attemptID uuid.UUID, p Payment, hadUncertain bool, sendErr error) error {
	kind, code := classifyProviderError(sendErr)
	switch kind {
	case provider.OutcomeRejectedPermanent:
		if hadUncertain {
			return cancelAfterReconciliation(persistCtx, tx, paymentID, attemptID, reconcileErrors{
				recorded: payenqueue.ErrReconciliationRequired,
				cancel:   payenqueue.ErrReconciliationRequired,
				fallback: payenqueue.ErrUnconfirmed,
			})
		}
		return w.finalizeDeclinedTx(persistCtx, tx, job, paymentID, attemptID, p, declineSpec{
			declineCode:    code.Error(),
			evidenceSource: EvidencePreSendRejected,
		})
	case provider.OutcomeConflict:
		return cancelAfterReconciliation(persistCtx, tx, paymentID, attemptID, reconcileErrors{
			recorded: code,
			cancel:   code,
			fallback: payenqueue.ErrUnconfirmed,
		})
	case provider.OutcomeRetryableConfig, provider.OutcomeRateLimited, provider.OutcomeUnavailablePreSend:
		if hadUncertain && job.Attempt >= job.MaxAttempts {
			return cancelAfterReconciliation(persistCtx, tx, paymentID, attemptID, reconcileErrors{
				recorded: code,
				cancel:   payenqueue.ErrReconciliationRequired,
				fallback: payenqueue.ErrUnconfirmed,
			})
		}
		return commitPaymentStatusUpdate(persistCtx, tx, `UPDATE app.payments
			SET status = CASE WHEN uncertain_since IS NOT NULL THEN 'uncertain' ELSE 'retryable' END,
				active_attempt_id = NULL,
				last_error_code = $2
			WHERE payment_id = $1 AND active_attempt_id = $3`,
			code, payenqueue.ErrUnconfirmed, paymentID, code.Error(), attemptID)
	default:
		caps := w.Provider.Capabilities()
		if !caps.LookupByReference || job.Attempt >= job.MaxAttempts {
			return cancelAfterReconciliation(persistCtx, tx, paymentID, attemptID, reconcileErrors{
				recorded: code,
				cancel:   payenqueue.ErrReconciliationRequired,
				fallback: payenqueue.ErrUnconfirmed,
			})
		}
		return commitPaymentStatusUpdate(persistCtx, tx, `UPDATE app.payments
			SET status = 'uncertain',
				active_attempt_id = NULL,
				uncertain_since = COALESCE(uncertain_since, last_dispatched_at, clock_timestamp()),
				last_error_code = $2
			WHERE payment_id = $1 AND active_attempt_id = $3`,
			code, payenqueue.ErrUnconfirmed, paymentID, code.Error(), attemptID)
	}
}

func (w *Worker) finishInquiry(ctx context.Context, job *river.Job[payenqueue.Args], paymentID, attemptID uuid.UUID, p Payment, res provider.InquiryResult, inqErr error) error {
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
		paymentID, attemptID).Scan(&existingChargeID)
	if err != nil {
		return payenqueue.ErrProviderUnavailable
	}

	if inqErr == nil {
		handled, outcomeErr := w.finishInquiryReply(persistCtx, tx, job, paymentID, attemptID, p, existingChargeID, res)
		if handled {
			return outcomeErr
		}
		inqErr = outcomeErr
	}
	return finishInquiryError(persistCtx, tx, job, paymentID, attemptID, existingChargeID, inqErr)
}

func (w *Worker) finishInquiryReply(persistCtx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID, attemptID uuid.UUID, p Payment, existingChargeID string, res provider.InquiryResult) (bool, error) {
	if !res.Found {
		return true, finishInquiryNotFound(persistCtx, tx, job, paymentID, attemptID, existingChargeID)
	}
	if err := validateChargeMatch(p, res.Charge); err != nil {
		return true, cancelAfterReconciliation(persistCtx, tx, paymentID, attemptID, reconcileErrors{
			recorded: payenqueue.ErrConflict,
			cancel:   payenqueue.ErrConflict,
			fallback: payenqueue.ErrProviderUnavailable,
		})
	}
	if existingChargeID != "" && existingChargeID != res.Charge.ProviderChargeID {
		return true, cancelAfterReconciliation(persistCtx, tx, paymentID, attemptID, reconcileErrors{
			recorded: payenqueue.ErrConflict,
			cancel:   payenqueue.ErrConflict,
			fallback: payenqueue.ErrProviderUnavailable,
		})
	}
	switch res.Charge.Status {
	case provider.StatusSucceeded:
		return true, w.finalizeSucceededTx(persistCtx, tx, job, paymentID, attemptID, p, res.Charge, EvidenceProviderInquiry)
	case provider.StatusDeclined:
		if strings.TrimSpace(res.Charge.DeclineCode) != "" {
			return true, w.finalizeDeclinedTx(persistCtx, tx, job, paymentID, attemptID, p, declineSpec{
				providerName:     res.Charge.ProviderName,
				providerChargeID: res.Charge.ProviderChargeID,
				declineCode:      res.Charge.DeclineCode,
				evidenceSource:   EvidenceProviderInquiry,
			})
		}
		return false, &provider.Error{Kind: provider.OutcomeInvalidReply, Code: payenqueue.ErrInvalidReply}
	case provider.StatusProcessing:
		return true, markInquiryProcessingTx(persistCtx, tx, job, paymentID, attemptID, res.Charge)
	default:
		return false, &provider.Error{Kind: provider.OutcomeInvalidReply, Code: payenqueue.ErrInvalidReply}
	}
}

func finishInquiryNotFound(persistCtx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID, attemptID uuid.UUID, existingChargeID string) error {
	if existingChargeID != "" {
		return cancelAfterReconciliation(persistCtx, tx, paymentID, attemptID, reconcileErrors{
			recorded: payenqueue.ErrConflict,
			cancel:   payenqueue.ErrConflict,
			fallback: payenqueue.ErrProviderUnavailable,
		})
	}
	if job.Attempt >= job.MaxAttempts {
		return cancelAfterReconciliation(persistCtx, tx, paymentID, attemptID, reconcileErrors{
			recorded: payenqueue.ErrNotFound,
			cancel:   payenqueue.ErrReconciliationRequired,
			fallback: payenqueue.ErrProviderUnavailable,
		})
	}
	return commitPaymentStatusUpdate(persistCtx, tx, `UPDATE app.payments
		SET status = 'uncertain',
			active_attempt_id = NULL,
			uncertain_since = COALESCE(uncertain_since, last_dispatched_at, clock_timestamp()),
			not_found_since = COALESCE(not_found_since, last_inquired_at, clock_timestamp()),
			last_error_code = $2
		WHERE payment_id = $1 AND active_attempt_id = $3`,
		payenqueue.ErrNotFound, payenqueue.ErrProviderUnavailable, paymentID, payenqueue.ErrNotFound.Error(), attemptID)
}

func markInquiryProcessingTx(persistCtx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID, attemptID uuid.UUID, charge provider.ChargeResult) error {
	if _, err := tx.Exec(persistCtx, `UPDATE app.payments
		SET status = 'processing',
			payment_token = NULL,
			active_attempt_id = NULL,
			provider_name = $2,
			provider_charge_id = $3,
			last_error_code = NULL
		WHERE payment_id = $1 AND active_attempt_id = $4`,
		paymentID, charge.ProviderName, charge.ProviderChargeID, attemptID); err != nil {
		return payenqueue.ErrProviderUnavailable
	}
	if job.Attempt >= job.MaxAttempts {
		if err := markNeedsReconciliationAfterProcessing(persistCtx, tx, paymentID, payenqueue.ErrProcessing); err != nil {
			return payenqueue.ErrProviderUnavailable
		}
		return river.JobCancel(payenqueue.ErrReconciliationRequired)
	}
	if err := postgres.Commit(persistCtx, tx); err != nil {
		return payenqueue.ErrProviderUnavailable
	}
	return payenqueue.ErrProcessing
}

func finishInquiryError(persistCtx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID, attemptID uuid.UUID, existingChargeID string, inqErr error) error {
	kind, code := classifyProviderError(inqErr)
	if kind == provider.OutcomeConflict {
		return cancelAfterReconciliation(persistCtx, tx, paymentID, attemptID, reconcileErrors{
			recorded: code,
			cancel:   code,
			fallback: payenqueue.ErrProviderUnavailable,
		})
	}
	if job.Attempt >= job.MaxAttempts {
		return cancelAfterReconciliation(persistCtx, tx, paymentID, attemptID, reconcileErrors{
			recorded: code,
			cancel:   payenqueue.ErrReconciliationRequired,
			fallback: payenqueue.ErrProviderUnavailable,
		})
	}
	nextStatus := "uncertain"
	if existingChargeID != "" {
		nextStatus = "processing"
	}
	return commitPaymentStatusUpdate(persistCtx, tx, `UPDATE app.payments
		SET status = $2,
			active_attempt_id = NULL,
			uncertain_since = CASE WHEN $2 = 'uncertain' THEN COALESCE(uncertain_since, last_dispatched_at, clock_timestamp()) ELSE uncertain_since END,
			last_error_code = $3
		WHERE payment_id = $1 AND active_attempt_id = $4`,
		code, payenqueue.ErrProviderUnavailable, paymentID, nextStatus, code.Error(), attemptID)
}

type reconcileErrors struct {
	recorded error
	cancel   error
	fallback error
}

func cancelAfterReconciliation(persistCtx context.Context, tx pgx.Tx, paymentID, attemptID uuid.UUID, errs reconcileErrors) error {
	if err := markNeedsReconciliationActive(persistCtx, tx, paymentID, attemptID, errs.recorded); err != nil {
		return errs.fallback
	}
	return river.JobCancel(errs.cancel)
}

func commitPaymentStatusUpdate(persistCtx context.Context, tx pgx.Tx, query string, resultErr, fallbackErr error, args ...any) error {
	if _, err := tx.Exec(persistCtx, query, args...); err != nil {
		return fallbackErr
	}
	if err := postgres.Commit(persistCtx, tx); err != nil {
		return fallbackErr
	}
	return resultErr
}

func (w *Worker) finalizeSucceededTx(ctx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID, attemptID uuid.UUID, p Payment, res provider.ChargeResult, evidenceSource string) error {
	eventID := uuid.NewV7()
	var decidedAt time.Time
	err := tx.QueryRow(ctx, `UPDATE app.payments
		SET status = 'succeeded',
			payment_token = NULL,
			active_attempt_id = NULL,
			provider_name = $2,
			provider_charge_id = $3,
			provider_replayed = COALESCE(provider_replayed, $4),
			decline_code = NULL,
			evidence_source = $5,
			outcome_event_id = $6,
			last_error_code = NULL,
			finalized_at = clock_timestamp()
		WHERE payment_id = $1 AND active_attempt_id = $7
		RETURNING finalized_at`,
		paymentID, res.ProviderName, res.ProviderChargeID, res.Replayed, evidenceSource, eventID, attemptID).Scan(&decidedAt)
	if err != nil {
		return payenqueue.ErrUnconfirmed
	}
	if w.OnSettledTx != nil {
		if err := w.OnSettledTx(ctx, tx, Outcome{
			EventID:          eventID.String(),
			TenantID:         p.TenantID,
			PaymentID:        p.ID,
			ReservationID:    p.ReservationID,
			OrderID:          p.OrderID,
			Status:           provider.StatusSucceeded,
			ProviderName:     res.ProviderName,
			ProviderChargeID: res.ProviderChargeID,
			EvidenceSource:   evidenceSource,
			DecidedAt:        decidedAt.UTC(),
		}); err != nil {
			return payenqueue.ErrUnconfirmed
		}
	}
	done, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
	if err != nil || done.State != rivertype.JobStateCompleted {
		return payenqueue.ErrUnconfirmed
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		if errors.Is(err, postgres.ErrCommitUnknown) && w.confirmFinalized(ctx, job.ID, paymentID, "succeeded") {
			return nil
		}
		return payenqueue.ErrUnconfirmed
	}
	return nil
}

type declineSpec struct {
	providerName     string
	providerChargeID string
	declineCode      string
	evidenceSource   string
	replayed         bool
}

func (w *Worker) finalizeDeclinedTx(ctx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID, attemptID uuid.UUID, p Payment, d declineSpec) error {
	eventID := uuid.NewV7()
	var provNameArg, provChargeArg *string
	if d.providerName != "" {
		provNameArg = &d.providerName
	}
	if d.providerChargeID != "" {
		provChargeArg = &d.providerChargeID
	}
	var (
		resolvedProvName   string
		resolvedProvCharge string
		decidedAt          time.Time
	)
	err := tx.QueryRow(ctx, `UPDATE app.payments
		SET status = 'declined',
			payment_token = NULL,
			active_attempt_id = NULL,
			provider_name = COALESCE($2, provider_name),
			provider_charge_id = COALESCE($3, provider_charge_id),
			provider_replayed = COALESCE(provider_replayed, $4),
			decline_code = $5,
			evidence_source = $6,
			outcome_event_id = $7,
			last_error_code = NULL,
			finalized_at = clock_timestamp()
		WHERE payment_id = $1 AND active_attempt_id = $8
		RETURNING COALESCE(provider_name, ''), COALESCE(provider_charge_id, ''), finalized_at`,
		paymentID, provNameArg, provChargeArg, d.replayed, d.declineCode, d.evidenceSource, eventID, attemptID).Scan(&resolvedProvName, &resolvedProvCharge, &decidedAt)
	if err != nil {
		return payenqueue.ErrUnconfirmed
	}
	if w.OnSettledTx != nil {
		if err := w.OnSettledTx(ctx, tx, Outcome{
			EventID:          eventID.String(),
			TenantID:         p.TenantID,
			PaymentID:        p.ID,
			ReservationID:    p.ReservationID,
			OrderID:          p.OrderID,
			Status:           provider.StatusDeclined,
			ProviderName:     resolvedProvName,
			ProviderChargeID: resolvedProvCharge,
			DeclineCode:      d.declineCode,
			EvidenceSource:   d.evidenceSource,
			DecidedAt:        decidedAt.UTC(),
		}); err != nil {
			return payenqueue.ErrUnconfirmed
		}
	}
	done, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
	if err != nil || done.State != rivertype.JobStateCompleted {
		return payenqueue.ErrUnconfirmed
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		if errors.Is(err, postgres.ErrCommitUnknown) && w.confirmFinalized(ctx, job.ID, paymentID, "declined") {
			return nil
		}
		return payenqueue.ErrUnconfirmed
	}
	return nil
}

func (w *Worker) declinePreSendAndComplete(ctx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args], paymentID uuid.UUID, p Payment, declineCode string) error {
	eventID := uuid.NewV7()
	var decidedAt time.Time
	err := tx.QueryRow(ctx, `UPDATE app.payments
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
		paymentID, declineCode, EvidencePreSendRejected, eventID, job.ID).Scan(&decidedAt)
	if err != nil {
		return err
	}
	if w.OnSettledTx != nil {
		if err := w.OnSettledTx(ctx, tx, Outcome{
			EventID:        eventID.String(),
			TenantID:       p.TenantID,
			PaymentID:      p.ID,
			ReservationID:  p.ReservationID,
			OrderID:        p.OrderID,
			Status:         provider.StatusDeclined,
			DeclineCode:    declineCode,
			EvidenceSource: EvidencePreSendRejected,
			DecidedAt:      decidedAt.UTC(),
		}); err != nil {
			return err
		}
	}
	return completeAndCommit(ctx, tx, job)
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

func effectiveUncertainOr(effective, fallback time.Time) time.Time {
	if effective.IsZero() {
		return fallback
	}
	return effective
}

func preSendError(ctx context.Context, err error) error {
	if errors.Is(err, context.Canceled) && ctx.Err() == context.Canceled {
		return context.Canceled
	}
	return err
}

func completeAndCommit(ctx context.Context, tx pgx.Tx, job *river.Job[payenqueue.Args]) error {
	done, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
	if err != nil {
		return err
	}
	if done.State != rivertype.JobStateCompleted {
		return errors.New("payment job completion rejected")
	}
	return postgres.Commit(ctx, tx)
}

func markNeedsReconciliation(ctx context.Context, tx pgx.Tx, paymentID uuid.UUID, jobID int64, uncertainSince time.Time, code error) error {
	_, err := tx.Exec(ctx, `UPDATE app.payments
		SET status = 'needs_reconciliation',
			active_attempt_id = NULL,
			uncertain_since = COALESCE(uncertain_since, $2),
			last_error_code = $3,
			river_job_id = $4,
			finalized_at = clock_timestamp()
		WHERE payment_id = $1`, paymentID, uncertainSince, code.Error(), jobID)
	if err != nil {
		return err
	}
	return postgres.Commit(ctx, tx)
}

func markNeedsReconciliationActive(ctx context.Context, tx pgx.Tx, paymentID, attemptID uuid.UUID, code error) error {
	_, err := tx.Exec(ctx, `UPDATE app.payments
		SET status = 'needs_reconciliation',
			active_attempt_id = NULL,
			uncertain_since = COALESCE(uncertain_since, last_dispatched_at, clock_timestamp()),
			last_error_code = $2,
			finalized_at = clock_timestamp()
		WHERE payment_id = $1 AND active_attempt_id = $3`, paymentID, code.Error(), attemptID)
	if err != nil {
		return err
	}
	return postgres.Commit(ctx, tx)
}

func markNeedsReconciliationAfterProcessing(ctx context.Context, tx pgx.Tx, paymentID uuid.UUID, code error) error {
	_, err := tx.Exec(ctx, `UPDATE app.payments
		SET status = 'needs_reconciliation',
			uncertain_since = COALESCE(uncertain_since, last_dispatched_at, clock_timestamp()),
			last_error_code = $2,
			finalized_at = clock_timestamp()
		WHERE payment_id = $1`, paymentID, code.Error())
	if err != nil {
		return err
	}
	return postgres.Commit(ctx, tx)
}

func markPrepareRetry(ctx context.Context, tx pgx.Tx, paymentID uuid.UUID, jobID int64, hadUncertain bool, uncertainSince *time.Time, code error) error {
	_, err := tx.Exec(ctx, `UPDATE app.payments
		SET status = CASE WHEN $5 THEN 'uncertain' ELSE 'retryable' END,
			active_attempt_id = NULL,
			uncertain_since = COALESCE(uncertain_since, $2::timestamptz),
			last_error_code = $3,
			river_job_id = $4
		WHERE payment_id = $1`, paymentID, uncertainSince, code.Error(), jobID, hadUncertain)
	if err != nil {
		return err
	}
	return postgres.Commit(ctx, tx)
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
