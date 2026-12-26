package svc

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"net/http"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/internal/api"
	"example.com/backend/examples/payments/internal/paymentstate"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	defaultPayBySeconds  = int64(900)
	maxPayBySeconds      = int64(86400)
	acquireTimeout       = 50 * time.Millisecond
	slowAcquireThreshold = 10 * time.Millisecond
	readTimeout          = 450 * time.Millisecond
	writeTimeout         = 2 * time.Second
	commitReserve        = 550 * time.Millisecond
	WriteReserve         = commitReserve + correlation.CallerReserve

	comparisonV1 = 1
	responseV1   = 1
)

var (
	ErrForbidden             = errors.New("payment_forbidden")
	ErrInvalid               = errors.New("payment_invalid")
	ErrNotFound              = errors.New("payment_not_found")
	ErrConflict              = errors.New("payment_conflict")
	ErrDependencyTimeout     = errors.New("payment_dependency_timeout")
	ErrDependencyUnavailable = errors.New("payment_dependency_unavailable")
	errQuery                 = errors.New("payment query failed")
)

type Actor struct {
	TenantID    string
	PrincipalID string
}

func (a Actor) valid() bool {
	return strict.ValidUUID(a.TenantID) && strict.ValidUUID(a.PrincipalID)
}

// StartPaymentScope defines the receipt and operation reference scope for key.
func (a Actor) StartPaymentScope(key string) idempotency.Scope {
	return idempotency.Scope{
		TenantID:    a.TenantID,
		PrincipalID: a.PrincipalID,
		Operation:   "payment.start",
		Key:         key,
	}
}

type StartRequest struct {
	ReservationID string
	OrderID       string
	AmountMinor   int64
	Currency      string
	PaymentToken  string
	PayBySeconds  int64
}

type AcceptedPayment struct {
	PaymentID     string                    `json:"payment_id"`
	ReservationID string                    `json:"reservation_id"`
	OrderID       string                    `json:"order_id,omitzero"`
	Status        api.AcceptedPaymentStatus `json:"status"`
}

type PaymentView struct {
	PaymentID     string            `json:"payment_id"`
	ReservationID string            `json:"reservation_id"`
	OrderID       string            `json:"order_id,omitzero"`
	AmountMinor   int64             `json:"amount_minor"`
	Currency      string            `json:"currency"`
	Status        api.PaymentStatus `json:"status"`
	CreatedAt     time.Time         `json:"created_at"`
	FinalizedAt   *time.Time        `json:"finalized_at,omitzero"`
}

type storedIntent struct {
	ReservationID string `json:"reservation_id"`
	OrderID       string `json:"order_id,omitzero"`
	AmountMinor   int64  `json:"amount_minor"`
	Currency      string `json:"currency"`
}

type Service struct {
	Pool     *pgxpool.Pool
	Inserter *river.Client[pgx.Tx]
}

func New(pool *pgxpool.Pool) (*Service, error) {
	if pool == nil {
		return nil, ErrInvalid
	}
	inserter, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return &Service{Pool: pool, Inserter: inserter}, nil
}

func (s *Service) db() postgres.Operation {
	return postgres.Operation{
		Pool:                 s.Pool,
		Message:              "payments postgres",
		MapError:             mapPaymentError,
		AcquireTimeout:       acquireTimeout,
		SlowAcquireThreshold: slowAcquireThreshold,
		CommitReserve:        commitReserve,
	}
}

func (s *Service) CheckAccess(ctx context.Context) error {
	if s == nil || s.Pool == nil || s.Inserter == nil {
		return ErrDependencyUnavailable
	}
	var ready bool
	err := s.Pool.QueryRow(ctx, `SELECT NOT pg_is_in_recovery()
		AND NOT current_setting('transaction_read_only')::boolean
		AND has_table_privilege('app.request_receipt', 'INSERT')
		AND `+payenqueue.InsertAccessSQL+readPaymentAccessSQL).Scan(&ready)
	if err != nil || !ready {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return postgres.ErrTarget
	}
	return idempotency.CheckReplay(ctx, s.Pool)
}

func (s *Service) Ready(ctx context.Context) bool {
	return s.CheckAccess(ctx) == nil
}

func (s *Service) StartPayment(parent context.Context, actor Actor, key string, req StartRequest) (AcceptedPayment, idempotency.Outcome, error) {
	if !actor.valid() {
		return AcceptedPayment{}, "", ErrForbidden
	}
	if !strict.ValidUUID(key) {
		return AcceptedPayment{}, "", ErrInvalid
	}
	if err := validateStartRequest(req); err != nil {
		return AcceptedPayment{}, "", err
	}
	if s == nil || s.Pool == nil || s.Inserter == nil {
		return AcceptedPayment{}, "", ErrDependencyUnavailable
	}
	scope := actor.StartPaymentScope(key)
	op, cancel := correlation.OperationContext(parent, writeTimeout)
	defer cancel()
	prepare := func(context.Context, pgx.Tx) (command.Candidate[AcceptedPayment], error) {
		// Old receipts without an order are replayable, but new payments require one.
		if req.OrderID == "" {
			return command.Candidate[AcceptedPayment]{}, ErrInvalid
		}
		accepted := AcceptedPayment{
			PaymentID:     uuid.NewV7().String(),
			ReservationID: req.ReservationID,
			OrderID:       req.OrderID,
			Status:        api.AcceptedPaymentStatusPending,
		}
		candidateReceipt, err := marshalReceipt(req, accepted)
		if err != nil {
			return command.Candidate[AcceptedPayment]{}, ErrInvalid
		}
		return command.Candidate[AcceptedPayment]{
			Value: accepted, Receipt: candidateReceipt,
			Apply: func(ctx context.Context, tx pgx.Tx, accepted AcceptedPayment) error {
				return s.startPaymentTx(ctx, tx, actor, accepted.PaymentID, req)
			},
		}, nil
	}
	return command.Run(op, s.db(), scope, ErrForbidden, prepare,
		func(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (AcceptedPayment, error) {
			return s.replay(ctx, db, actor, saved, req)
		})
}

func (s *Service) startPaymentTx(ctx context.Context, tx pgx.Tx, actor Actor, paymentID string, req StartRequest) error {
	payBySec := cmp.Or(req.PayBySeconds, defaultPayBySeconds)
	_, err := payenqueue.StartTx(ctx, tx, s.Inserter, payenqueue.Spec{
		PaymentID:     paymentID,
		TenantID:      actor.TenantID,
		PrincipalID:   actor.PrincipalID,
		ReservationID: req.ReservationID,
		OrderID:       req.OrderID,
		AmountMinor:   req.AmountMinor,
		Currency:      req.Currency,
		PaymentToken:  req.PaymentToken,
		PayBy:         time.Now().UTC().Add(time.Duration(payBySec) * time.Second),
	})
	switch {
	case errors.Is(err, payenqueue.ErrReservationPaymentExists):
		return ErrConflict
	case errors.Is(err, payenqueue.ErrInvalid):
		return ErrInvalid
	default:
		return err
	}
}

const readPaymentAccessSQL = `
	AND (SELECT bool_and(has_column_privilege('app.payments', col, 'SELECT'))
		FROM unnest(ARRAY['payment_id','tenant_id','principal_id','reservation_id','order_id',
			'amount_minor','currency','pay_by','status','last_error_code','created_at','finalized_at']) AS col)`

func (s *Service) GetPayment(parent context.Context, actor Actor, paymentID string) (PaymentView, error) {
	if !actor.valid() {
		return PaymentView{}, ErrForbidden
	}
	if !strict.ValidUUID(paymentID) {
		return PaymentView{}, ErrInvalid
	}
	if s == nil || s.Pool == nil {
		return PaymentView{}, ErrDependencyUnavailable
	}
	ctx, cancel := correlation.OperationContext(parent, readTimeout)
	defer cancel()
	return s.db().Read(ctx, "read", func(conn *pgx.Conn) (PaymentView, error) {
		v := PaymentView{PaymentID: paymentID}
		var dbStatus string
		var markedForReview bool
		err := conn.QueryRow(ctx, `SELECT reservation_id::text, COALESCE(order_id::text, ''), amount_minor, currency, status,
			last_error_code IS NOT DISTINCT FROM '`+paymentstate.ReviewCode+`', created_at, finalized_at
		FROM app.payments
		WHERE payment_id = $1 AND tenant_id = $2 AND principal_id = $3`,
			paymentID, actor.TenantID, actor.PrincipalID).Scan(
			&v.ReservationID, &v.OrderID, &v.AmountMinor, &v.Currency, &dbStatus,
			&markedForReview, &v.CreatedAt, &v.FinalizedAt,
		)
		v.Status = publicStatus(paymentstate.Status(dbStatus), markedForReview)
		return v, err
	})
}

func (*Service) replay(ctx context.Context, db idempotency.RowQuerier, actor Actor, saved idempotency.Receipt, req StartRequest) (AcceptedPayment, error) {
	accepted, err := decodeAcceptedPayment(saved)
	if err != nil {
		return AcceptedPayment{}, err
	}
	var ownerExists bool
	err = db.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM app.payments
		WHERE payment_id = $1 AND tenant_id = $2 AND principal_id = $3
	)`, accepted.PaymentID, actor.TenantID, actor.PrincipalID).Scan(&ownerExists)
	if err != nil {
		return AcceptedPayment{}, err
	}
	if !ownerExists {
		return AcceptedPayment{}, ErrForbidden
	}
	_, err = saved.Match(func(version int, raw jsontext.Value) (bool, error) {
		return matchStoredIntent(version, raw, accepted, req)
	})
	if err != nil {
		return AcceptedPayment{}, err
	}
	return accepted, nil
}

func decodeAcceptedPayment(saved idempotency.Receipt) (AcceptedPayment, error) {
	var accepted AcceptedPayment
	if saved.ResponseVersion != responseV1 || saved.HTTPStatus != http.StatusAccepted ||
		json.Unmarshal(saved.Response, &accepted, json.RejectUnknownMembers(true)) != nil ||
		!strict.ValidUUID(accepted.PaymentID) || !strict.ValidUUID(accepted.ReservationID) ||
		accepted.Status != api.AcceptedPaymentStatusPending || (accepted.OrderID != "" && !strict.ValidUUID(accepted.OrderID)) {
		return AcceptedPayment{}, idempotency.ErrUnresolved
	}
	return accepted, nil
}

func matchStoredIntent(version int, raw jsontext.Value, accepted AcceptedPayment, req StartRequest) (bool, error) {
	var orig storedIntent
	if version != comparisonV1 || json.Unmarshal(raw, &orig, json.RejectUnknownMembers(true)) != nil ||
		orig.ReservationID != accepted.ReservationID || orig.OrderID != accepted.OrderID ||
		orig.AmountMinor <= 0 || !payenqueue.ValidCurrency(orig.Currency) {
		return false, idempotency.ErrUnresolved
	}
	return orig == req.storedIntent(), nil
}

func (req StartRequest) storedIntent() storedIntent {
	return storedIntent{
		ReservationID: req.ReservationID,
		OrderID:       req.OrderID,
		AmountMinor:   req.AmountMinor,
		Currency:      req.Currency,
	}
}

func marshalReceipt(req StartRequest, accepted AcceptedPayment) (idempotency.Receipt, error) {
	intent, err := json.Marshal(req.storedIntent())
	if err != nil {
		return idempotency.Receipt{}, err
	}
	resp, err := json.Marshal(accepted)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	return idempotency.Receipt{
		ComparisonVersion: comparisonV1,
		Intent:            intent,
		ResponseVersion:   responseV1,
		HTTPStatus:        http.StatusAccepted,
		Response:          resp,
	}, nil
}

func publicStatus(dbStatus paymentstate.Status, markedForReview bool) api.PaymentStatus {
	switch dbStatus {
	case paymentstate.StatusPending:
		return api.PaymentStatusPending
	case paymentstate.StatusSucceeded:
		return api.PaymentStatusSucceeded
	case paymentstate.StatusDeclined:
		return api.PaymentStatusDeclined
	case paymentstate.StatusUncertain, paymentstate.StatusProcessing:
		if !markedForReview {
			return api.PaymentStatusProcessing
		}
	}
	return api.PaymentStatusUnderReview
}

func validateStartRequest(req StartRequest) error {
	if !strict.ValidUUID(req.ReservationID) || req.AmountMinor <= 0 || !payenqueue.ValidCurrency(req.Currency) {
		return ErrInvalid
	}
	if req.OrderID != "" && !strict.ValidUUID(req.OrderID) {
		return ErrInvalid
	}
	if !payenqueue.ValidPaymentToken(req.PaymentToken) {
		return ErrInvalid
	}
	if req.PayBySeconds < 0 || req.PayBySeconds > maxPayBySeconds {
		return ErrInvalid
	}
	return nil
}

func mapPaymentError(ctx context.Context, err error) postgres.Result {
	switch {
	case errors.Is(err, ErrConflict):
		return postgres.Result{Outcome: "conflict", Cause: "conflict", Err: ErrConflict}
	case errors.Is(err, ErrInvalid):
		return postgres.Result{Outcome: "failed", Cause: "invalid", Err: ErrInvalid}
	case errors.Is(err, ErrForbidden):
		return postgres.Result{Outcome: "denied", Cause: "denied", Err: ErrForbidden}
	case errors.Is(err, ErrNotFound), errors.Is(err, pgx.ErrNoRows):
		return postgres.Result{Outcome: "not_found", Cause: "not_found", Err: ErrNotFound}
	case errors.Is(err, idempotency.ErrMismatch):
		return postgres.Result{Outcome: "mismatch", Cause: "mismatch", Err: idempotency.ErrMismatch}
	case errors.Is(err, idempotency.ErrUnresolved):
		return postgres.Result{Outcome: "outcome_unknown", Cause: "unresolved", Err: idempotency.ErrUnresolved}
	case errors.Is(err, ErrDependencyTimeout):
		return postgres.Result{Outcome: "timeout", Cause: "deadline", Err: ErrDependencyTimeout}
	case errors.Is(err, ErrDependencyUnavailable):
		return postgres.Result{Outcome: "unavailable", Cause: "failed", Err: ErrDependencyUnavailable}
	}
	kind, outcome, cause := postgres.TechnicalOutcome(ctx, err)
	switch kind {
	case postgres.Canceled:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: context.Canceled}
	case postgres.Timeout:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: ErrDependencyTimeout}
	case postgres.Unavailable:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: ErrDependencyUnavailable}
	case postgres.Target:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: postgres.ErrTarget}
	default:
		return postgres.Result{Outcome: "failed", Cause: cause, Err: errQuery}
	}
}
