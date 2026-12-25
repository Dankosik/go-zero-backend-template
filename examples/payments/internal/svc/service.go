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
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	OperationStartPayment = "payment.start"
	defaultPayBySeconds   = int64(900)
	maxPayBySeconds       = int64(86400)
	acquireTimeout        = 50 * time.Millisecond
	slowAcquireThreshold  = 10 * time.Millisecond
	readTimeout           = 450 * time.Millisecond
	writeTimeout          = 2 * time.Second
	commitReserve         = 550 * time.Millisecond
	WriteReserve          = commitReserve + correlation.CallerReserve
)

var (
	ErrForbidden             = errors.New("payment_forbidden")
	ErrInvalid               = errors.New("payment_invalid")
	ErrNotFound              = errors.New("payment_not_found")
	ErrConflict              = errors.New("payment_conflict")
	ErrDependencyTimeout     = errors.New("payment_dependency_timeout")
	ErrDependencyUnavailable = errors.New("payment_dependency_unavailable")
)

type Actor struct {
	TenantID    string
	PrincipalID string
}

func (a Actor) valid() bool {
	return strict.ValidUUID(a.TenantID) && strict.ValidUUID(a.PrincipalID)
}

type StartRequest struct {
	ReservationID string `json:"reservation_id"`
	OrderID       string `json:"order_id,omitzero"`
	AmountMinor   int64  `json:"amount_minor"`
	Currency      string `json:"currency"`
	PaymentToken  string `json:"payment_token"`
	PayBySeconds  int64  `json:"pay_by_seconds,omitzero"`
}

type AcceptedPayment struct {
	PaymentID     string `json:"payment_id"`
	ReservationID string `json:"reservation_id"`
	OrderID       string `json:"order_id,omitzero"`
	Status        string `json:"status"`
}

type PaymentView struct {
	PaymentID     string     `json:"payment_id"`
	ReservationID string     `json:"reservation_id"`
	OrderID       string     `json:"order_id,omitzero"`
	AmountMinor   int64      `json:"amount_minor"`
	Currency      string     `json:"currency"`
	Status        string     `json:"status"`
	DeclineCode   string     `json:"decline_code,omitzero"`
	CreatedAt     time.Time  `json:"created_at"`
	FinalizedAt   *time.Time `json:"finalized_at,omitzero"`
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

func (s *Service) db() postgres.Observer {
	return postgres.Observer{
		Pool:     s.Pool,
		Message:  "payments postgres",
		MapError: mapPaymentError,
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
		AND `+payenqueue.AccessSQL).Scan(&ready)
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

type startResult struct {
	accepted AcceptedPayment
	outcome  idempotency.Outcome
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
	scope := idempotency.Scope{
		TenantID:    actor.TenantID,
		PrincipalID: actor.PrincipalID,
		Operation:   OperationStartPayment,
		Key:         key,
	}
	if correlation.OperationRef(parent) == "" {
		parent = correlation.WithOperationRef(parent, scope.Ref())
	}
	op, cancel := correlation.OperationContext(parent, writeTimeout)
	defer cancel()
	work, stop := postgres.WorkContext(op, commitReserve)
	defer stop()

	db := s.db()
	conn, err := db.Acquire(work, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return AcceptedPayment{}, "", err
	}
	defer func() {
		if conn != nil {
			conn.Release()
		}
	}()

	lookupStart := time.Now()
	if saved, err := idempotency.Lookup(work, conn, scope); err == nil {
		replayed, err := s.replay(work, conn, actor, saved, req)
		conn.Release()
		conn = nil
		if err := db.Observe(work, "replay", lookupStart, err); err != nil {
			recordPaymentOutcome(parent, err)
			return AcceptedPayment{}, "", err
		}
		idempotency.RecordOutcome(parent, OperationStartPayment, idempotency.OutcomeReplayed)
		return replayed, idempotency.OutcomeReplayed, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		conn.Release()
		conn = nil
		return AcceptedPayment{}, "", db.Observe(work, "lookup", lookupStart, err)
	}

	if req.OrderID == "" {
		return AcceptedPayment{}, "", ErrInvalid
	}
	writeConn := conn
	conn = nil
	res, err := postgres.Write(op, writeConn, commitReserve, db, func(ctx context.Context, tx pgx.Tx) (startResult, bool, error) {
		return s.startPaymentTx(ctx, db, tx, actor, scope, req)
	})
	if err != nil {
		recordPaymentOutcome(parent, err)
		return AcceptedPayment{}, "", err
	}
	idempotency.RecordOutcome(parent, OperationStartPayment, res.outcome)
	return res.accepted, res.outcome, nil
}

func recordPaymentOutcome(ctx context.Context, err error) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		idempotency.RecordOutcome(ctx, OperationStartPayment, idempotency.OutcomeUnknown)
	case errors.Is(err, idempotency.ErrMismatch):
		idempotency.RecordOutcome(ctx, OperationStartPayment, idempotency.OutcomeMismatch)
	case errors.Is(err, ErrForbidden):
		idempotency.RecordOutcome(ctx, OperationStartPayment, idempotency.OutcomeDenied)
	case errors.Is(err, postgres.ErrCommitAborted):
		idempotency.RecordOutcome(ctx, OperationStartPayment, idempotency.OutcomeAborted)
	}
}

func (s *Service) startPaymentTx(ctx context.Context, db postgres.Observer, tx pgx.Tx, actor Actor, scope idempotency.Scope, req StartRequest) (startResult, bool, error) {
	accepted := AcceptedPayment{
		PaymentID:     uuid.NewV7().String(),
		ReservationID: req.ReservationID,
		OrderID:       req.OrderID,
		Status:        "pending",
	}
	candidate, err := marshalReceipt(req, accepted)
	if err != nil {
		return startResult{}, false, ErrInvalid
	}
	saved, inserted, err := idempotency.SaveTx(ctx, tx, scope, candidate)
	if err != nil {
		return startResult{}, false, err
	}
	if !inserted {
		replayStart := time.Now()
		winner, err := s.replay(ctx, tx, actor, saved, req)
		if err != nil {
			return startResult{}, false, err
		}
		_ = db.Observe(ctx, "replay", replayStart, nil)
		return startResult{accepted: winner, outcome: idempotency.OutcomeReplayedRace}, false, nil
	}
	payBySec := cmp.Or(req.PayBySeconds, defaultPayBySeconds)
	_, err = payenqueue.StartTx(ctx, tx, s.Inserter, payenqueue.Spec{
		PaymentID:     accepted.PaymentID,
		TenantID:      actor.TenantID,
		PrincipalID:   actor.PrincipalID,
		ReservationID: req.ReservationID,
		OrderID:       req.OrderID,
		AmountMinor:   req.AmountMinor,
		Currency:      req.Currency,
		PaymentToken:  req.PaymentToken,
		PayBy:         time.Now().UTC().Add(time.Duration(payBySec) * time.Second),
	})
	if err != nil {
		switch {
		case errors.Is(err, payenqueue.ErrReservationPaymentExists):
			return startResult{}, false, ErrConflict
		case errors.Is(err, payenqueue.ErrInvalid):
			return startResult{}, false, ErrInvalid
		default:
			return startResult{}, false, err
		}
	}
	return startResult{accepted: accepted, outcome: idempotency.OutcomeCreated}, true, nil
}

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
	db := s.db()
	conn, err := db.Acquire(ctx, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return PaymentView{}, err
	}
	defer conn.Release()
	var (
		v        PaymentView
		dbStatus string
	)
	v.PaymentID = paymentID
	start := time.Now()
	err = conn.QueryRow(ctx, `SELECT reservation_id::text, COALESCE(order_id::text, ''), amount_minor, currency, status,
			COALESCE(decline_code, ''), created_at, finalized_at
		FROM app.payments
		WHERE payment_id = $1 AND tenant_id = $2 AND principal_id = $3`,
		paymentID, actor.TenantID, actor.PrincipalID).Scan(
		&v.ReservationID, &v.OrderID, &v.AmountMinor, &v.Currency, &dbStatus,
		&v.DeclineCode, &v.CreatedAt, &v.FinalizedAt,
	)
	conn.Release()
	if err := db.Observe(ctx, "read", start, err); err != nil {
		return PaymentView{}, err
	}
	v.Status = publicStatus(dbStatus)
	return v, nil
}

func (*Service) replay(ctx context.Context, db idempotency.RowQuerier, actor Actor, saved idempotency.Receipt, req StartRequest) (AcceptedPayment, error) {
	var accepted AcceptedPayment
	if saved.ResponseVersion != 1 || saved.HTTPStatus != http.StatusAccepted ||
		json.Unmarshal(saved.Response, &accepted, json.RejectUnknownMembers(true)) != nil ||
		!strict.ValidUUID(accepted.PaymentID) || !strict.ValidUUID(accepted.ReservationID) {
		return AcceptedPayment{}, idempotency.ErrUnresolved
	}
	var ownerExists bool
	err := db.QueryRow(ctx, `SELECT EXISTS (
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
		var orig storedIntent
		if version != 1 || json.Unmarshal(raw, &orig, json.RejectUnknownMembers(true)) != nil {
			return false, idempotency.ErrUnresolved
		}
		return orig.ReservationID == req.ReservationID &&
			orig.OrderID == req.OrderID &&
			orig.AmountMinor == req.AmountMinor &&
			orig.Currency == req.Currency, nil
	})
	if err != nil {
		return AcceptedPayment{}, err
	}
	return accepted, nil
}

func marshalReceipt(req StartRequest, accepted AcceptedPayment) (idempotency.Receipt, error) {
	intent, err := json.Marshal(storedIntent{
		ReservationID: req.ReservationID,
		OrderID:       req.OrderID,
		AmountMinor:   req.AmountMinor,
		Currency:      req.Currency,
	})
	if err != nil {
		return idempotency.Receipt{}, err
	}
	resp, err := json.Marshal(accepted)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	return idempotency.Receipt{
		ComparisonVersion: 1,
		Intent:            intent,
		ResponseVersion:   1,
		HTTPStatus:        http.StatusAccepted,
		Response:          resp,
	}, nil
}

func publicStatus(dbStatus string) string {
	switch dbStatus {
	case "pending", "retryable":
		return "pending"
	case "dispatching", "reconciling", "uncertain", "processing":
		return "processing"
	case "succeeded":
		return "succeeded"
	case "declined":
		return "declined"
	default:
		return "under_review"
	}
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
		return postgres.Result{Outcome: "unavailable", Cause: cause, Err: ErrDependencyUnavailable}
	}
}
