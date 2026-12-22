package svc

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"net/http"
	"time"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
)

const (
	OperationStartPayment = "payment.start"
	defaultPayBySeconds   = int64(900)
	maxPayBySeconds       = int64(86400)
	acquireTimeout        = 50 * time.Millisecond
	slowAcquireThreshold  = 10 * time.Millisecond
	writeTimeout          = 2 * time.Second
	commitReserve         = 550 * time.Millisecond
	WriteReserve          = commitReserve + local.CallerReserve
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
	return validUUID(a.TenantID) && validUUID(a.PrincipalID)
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
	if !validUUID(key) {
		return AcceptedPayment{}, "", ErrInvalid
	}
	if err := validateStartRequest(req); err != nil {
		return AcceptedPayment{}, "", err
	}
	scope := idempotency.Scope{
		TenantID:    actor.TenantID,
		PrincipalID: actor.PrincipalID,
		Operation:   OperationStartPayment,
		Key:         key,
	}
	if local.OperationRef(parent) == "" {
		parent = local.WithOperationRef(parent, scope.Ref())
	}
	op, cancel := local.OperationContext(parent, writeTimeout)
	defer cancel()
	work, stop := postgres.WorkContext(op, commitReserve)
	defer stop()

	lookupStart := time.Now()
	if saved, err := idempotency.Lookup(work, s.Pool, scope); err == nil {
		replayed, err := s.replay(work, s.Pool, actor, saved, req)
		if err = s.classifyAndObserve(work, "replay", lookupStart, err); err != nil {
			return AcceptedPayment{}, "", err
		}
		return replayed, idempotency.OutcomeReplayed, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return AcceptedPayment{}, "", s.classifyAndObserve(work, "lookup", lookupStart, err)
	}

	if req.OrderID == "" {
		return AcceptedPayment{}, "", ErrInvalid
	}
	conn, err := s.acquire(work)
	if err != nil {
		return AcceptedPayment{}, "", err
	}
	res, err := postgres.Write(op, work, conn, s.writeResult, func(tx pgx.Tx) (startResult, bool, error) {
		paymentUUID, err := uuid.NewV7()
		if err != nil {
			return startResult{}, false, ErrDependencyUnavailable
		}
		accepted := AcceptedPayment{
			PaymentID:     paymentUUID.String(),
			ReservationID: req.ReservationID,
			OrderID:       req.OrderID,
			Status:        "pending",
		}
		candidate, err := marshalReceipt(req, accepted)
		if err != nil {
			return startResult{}, false, ErrInvalid
		}
		saved, inserted, err := idempotency.SaveTx(work, tx, scope, candidate)
		if err != nil {
			return startResult{}, false, err
		}
		if !inserted {
			replayStart := time.Now()
			winner, err := s.replay(work, tx, actor, saved, req)
			if err = s.classifyAndObserve(work, "replay", replayStart, err); err != nil {
				return startResult{}, false, err
			}
			return startResult{accepted: winner, outcome: idempotency.OutcomeReplayedRace}, false, nil
		}
		payBySec := req.PayBySeconds
		if payBySec == 0 {
			payBySec = defaultPayBySeconds
		}
		_, err = payenqueue.StartTx(work, tx, s.Inserter, payenqueue.Spec{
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
			if errors.Is(err, payenqueue.ErrReservationPaymentExists) {
				return startResult{}, false, ErrConflict
			}
			if errors.Is(err, payenqueue.ErrInvalid) {
				return startResult{}, false, ErrInvalid
			}
			return startResult{}, false, err
		}
		return startResult{accepted: accepted, outcome: idempotency.OutcomeCreated}, true, nil
	})
	if err != nil {
		return AcceptedPayment{}, "", err
	}
	return res.accepted, res.outcome, nil
}

func (s *Service) GetPayment(ctx context.Context, actor Actor, paymentID string) (PaymentView, error) {
	if !actor.valid() {
		return PaymentView{}, ErrForbidden
	}
	if !validUUID(paymentID) {
		return PaymentView{}, ErrInvalid
	}
	var (
		v           PaymentView
		orderID     *string
		dbStatus    string
		declineCode *string
	)
	v.PaymentID = paymentID
	start := time.Now()
	err := s.Pool.QueryRow(ctx, `SELECT reservation_id::text, order_id::text, amount_minor, currency, status,
			decline_code, created_at, finalized_at
		FROM app.payments
		WHERE payment_id = $1 AND tenant_id = $2 AND principal_id = $3`,
		paymentID, actor.TenantID, actor.PrincipalID).Scan(
		&v.ReservationID, &orderID, &v.AmountMinor, &v.Currency, &dbStatus,
		&declineCode, &v.CreatedAt, &v.FinalizedAt,
	)
	if err != nil {
		return PaymentView{}, s.classifyAndObserve(ctx, "read", start, err)
	}
	s.observe(ctx, "read", time.Since(start), nil, "none")
	if orderID != nil {
		v.OrderID = *orderID
	}
	v.Status = publicStatus(dbStatus)
	if declineCode != nil {
		v.DeclineCode = *declineCode
	}
	return v, nil
}

func (s *Service) replay(ctx context.Context, db idempotency.RowQuerier, actor Actor, saved idempotency.Receipt, req StartRequest) (AcceptedPayment, error) {
	var accepted AcceptedPayment
	if saved.ResponseVersion != 1 || saved.HTTPStatus != http.StatusAccepted ||
		jsonv2.Unmarshal(saved.Response, &accepted, jsonv2.RejectUnknownMembers(true)) != nil ||
		!validUUID(accepted.PaymentID) || !validUUID(accepted.ReservationID) {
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
	_, err = saved.Match(func(version int, raw json.RawMessage) (bool, error) {
		var orig storedIntent
		if version != 1 || jsonv2.Unmarshal(raw, &orig, jsonv2.RejectUnknownMembers(true)) != nil {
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
	intent, err := jsonv2.Marshal(storedIntent{
		ReservationID: req.ReservationID,
		OrderID:       req.OrderID,
		AmountMinor:   req.AmountMinor,
		Currency:      req.Currency,
	})
	if err != nil {
		return idempotency.Receipt{}, err
	}
	resp, err := jsonv2.Marshal(accepted)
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
	if !validUUID(req.ReservationID) || req.AmountMinor <= 0 || len(req.Currency) != 3 {
		return ErrInvalid
	}
	if req.OrderID != "" && !validUUID(req.OrderID) {
		return ErrInvalid
	}
	for i := range 3 {
		if req.Currency[i] < 'A' || req.Currency[i] > 'Z' {
			return ErrInvalid
		}
	}
	if !payenqueue.ValidPaymentToken(req.PaymentToken) {
		return ErrInvalid
	}
	if req.PayBySeconds < 0 || req.PayBySeconds > maxPayBySeconds {
		return ErrInvalid
	}
	return nil
}

func validUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}

func (s *Service) acquire(ctx context.Context) (*pgxpool.Conn, error) {
	start := time.Now()
	conn, err := postgres.Acquire(ctx, s.Pool, acquireTimeout)
	if err == nil {
		if elapsed := time.Since(start); elapsed >= slowAcquireThreshold {
			s.observe(ctx, "acquire", elapsed, nil, "none")
		}
		return conn, nil
	}
	if ctx.Err() != nil {
		return nil, s.classifyAndObserve(ctx, "acquire", start, err)
	}
	_, cause := postgres.Classify(ctx, err)
	s.observe(ctx, "acquire", time.Since(start), ErrDependencyUnavailable, cause)
	return nil, ErrDependencyUnavailable
}

func (s *Service) writeResult(ctx context.Context, phase string, start time.Time, err error) error {
	if phase == "commit" || phase == "rollback" {
		_, cause := postgres.Classify(ctx, err)
		s.observe(ctx, phase, time.Since(start), err, cause)
		return err
	}
	if err != nil {
		return s.classifyAndObserve(ctx, phase, start, err)
	}
	if phase == "write" {
		s.observe(ctx, phase, time.Since(start), nil, "none")
	}
	return nil
}

func (s *Service) classifyAndObserve(ctx context.Context, phase string, start time.Time, err error) error {
	cause, result := classifyError(ctx, err)
	s.observe(ctx, phase, time.Since(start), result, cause)
	return result
}

func classifyError(ctx context.Context, err error) (string, error) {
	if err == nil {
		return "none", nil
	}
	switch {
	case errors.Is(err, ErrConflict):
		return "conflict", ErrConflict
	case errors.Is(err, ErrInvalid):
		return "invalid", ErrInvalid
	case errors.Is(err, ErrForbidden):
		return "denied", ErrForbidden
	case errors.Is(err, ErrNotFound), errors.Is(err, pgx.ErrNoRows):
		return "not_found", ErrNotFound
	case errors.Is(err, idempotency.ErrMismatch):
		return "mismatch", idempotency.ErrMismatch
	case errors.Is(err, idempotency.ErrUnresolved):
		return "unresolved", idempotency.ErrUnresolved
	}
	kind, cause := postgres.Classify(ctx, err)
	switch kind {
	case postgres.Canceled:
		return cause, context.Canceled
	case postgres.Timeout:
		return cause, ErrDependencyTimeout
	case postgres.Unavailable:
		return cause, ErrDependencyUnavailable
	case postgres.Target:
		return cause, postgres.ErrTarget
	default:
		return cause, ErrDependencyUnavailable
	}
}

func (s *Service) observe(ctx context.Context, phase string, elapsed time.Duration, result error, cause string) {
	postgres.Observe(ctx, s.Pool, "payments postgres", phase, elapsed, observeOutcome(result), cause)
}

func observeOutcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		return "outcome_unknown"
	case errors.Is(err, idempotency.ErrMismatch):
		return "mismatch"
	case errors.Is(err, ErrConflict):
		return "conflict"
	case errors.Is(err, ErrForbidden):
		return "denied"
	case errors.Is(err, ErrNotFound):
		return "not_found"
	case errors.Is(err, postgres.ErrCommitAborted):
		return "aborted"
	case errors.Is(err, ErrDependencyTimeout), errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, ErrDependencyUnavailable), errors.Is(err, postgres.ErrTarget):
		return "unavailable"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "failed"
	}
}
