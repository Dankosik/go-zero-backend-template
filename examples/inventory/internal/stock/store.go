package stock

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
)

const (
	acquireTimeout       = 50 * time.Millisecond
	slowAcquireThreshold = 10 * time.Millisecond
	readTimeout          = 450 * time.Millisecond
	writeTimeout         = 1350 * time.Millisecond
	commitReserve        = 550 * time.Millisecond
	WriteReserve         = commitReserve + correlation.CallerReserve
	maxSKULength         = 128
	maxEvidenceLength    = 256
)

var (
	ErrInvalidInput          = errors.New("invalid inventory request")
	ErrForbidden             = errors.New("inventory access denied")
	ErrNotFound              = errors.New("reservation not found")
	ErrUnavailable           = errors.New("stock unavailable")
	ErrAlreadyConfirmed      = errors.New("reservation already confirmed")
	ErrAlreadyReleased       = errors.New("reservation already released")
	ErrDependencyTimeout     = errors.New("inventory database timed out")
	ErrDependencyUnavailable = errors.New("inventory database unavailable")
	errQuery                 = errors.New("inventory query failed")
)

type Actor struct {
	TenantID    uuid.UUID
	PrincipalID uuid.UUID
}

func (a Actor) Valid() bool {
	return a.TenantID != uuid.Nil && a.PrincipalID != uuid.Nil
}

type Action string

const (
	ActionReserve Action = "stock.reserve"
	ActionConfirm Action = "stock.confirm"
	ActionRelease Action = "stock.release"
	ActionRead    Action = "stock.read"
)

type State string

const (
	StateReserved  State = "reserved"
	StateConfirmed State = "confirmed"
	StateReleased  State = "released"
)

type Outcome string

const (
	OutcomeConfirmed Outcome = "confirmed"
	OutcomeReleased  Outcome = "released"
)

type Reason string

const (
	ReasonPaymentSettled         Reason = "payment_settled"
	ReasonPaymentDeclined        Reason = "payment_declined"
	ReasonPaymentCancelled       Reason = "payment_cancelled"
	ReasonPaymentReversed        Reason = "payment_reversed"
	ReasonCancelledBeforePayment Reason = "cancelled_before_payment"
	ReasonOperatorRemedy         Reason = "operator_remedy"
)

func ValidReason(outcome Outcome, reason Reason) bool {
	switch outcome {
	case OutcomeConfirmed:
		return reason == ReasonPaymentSettled
	case OutcomeReleased:
		switch reason {
		case ReasonPaymentDeclined, ReasonPaymentCancelled, ReasonPaymentReversed,
			ReasonCancelledBeforePayment, ReasonOperatorRemedy:
			return true
		default:
			return false
		}
	}
	return false
}

type Reservation struct {
	ID          uuid.UUID  `json:"id"`
	OrderID     uuid.UUID  `json:"orderId"`
	SKU         string     `json:"sku"`
	Quantity    int64      `json:"quantity"`
	State       State      `json:"state"`
	Reason      Reason     `json:"reason,omitempty"`
	EvidenceRef string     `json:"evidenceRef,omitempty"`
	CreatedAt   time.Time  `json:"createdAt"`
	DecidedAt   *time.Time `json:"decidedAt,omitempty"`
}

type Decision struct {
	ReservationID uuid.UUID `json:"reservationId"`
	OrderID       uuid.UUID `json:"orderId"`
	Outcome       Outcome   `json:"outcome"`
	Reason        Reason    `json:"reason"`
	EvidenceRef   string    `json:"evidenceRef"`
	DecidedAt     time.Time `json:"decidedAt"`
	Replayed      bool      `json:"-"`
}

type ReserveRequest struct {
	OrderID  uuid.UUID
	SKU      string
	Quantity int64
	Key      uuid.UUID
}

type DecisionRequest struct {
	ReservationID uuid.UUID
	OrderID       uuid.UUID
	Key           uuid.UUID
	Reason        Reason
	EvidenceRef   string
}

type Authorizer func(ctx context.Context, db idempotency.RowQuerier, actor Actor, action Action, target Reservation) error

type Store struct {
	DB            *pgxpool.Pool
	Authorize     Authorizer
	AfterReserve  func(context.Context, pgx.Tx, Reservation) error
	AfterDecision func(context.Context, pgx.Tx, Decision) error
}

func validText(s string, maxLen int) bool {
	return s != "" && len(s) <= maxLen && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func validateReserveRequest(req ReserveRequest) error {
	if req.OrderID == uuid.Nil || req.Key == uuid.Nil || !validText(req.SKU, maxSKULength) || req.Quantity <= 0 {
		return ErrInvalidInput
	}
	return nil
}

func validateDecisionRequest(outcome Outcome, req DecisionRequest) error {
	if req.ReservationID == uuid.Nil || req.OrderID == uuid.Nil || req.Key == uuid.Nil ||
		!ValidReason(outcome, req.Reason) || !validText(req.EvidenceRef, maxEvidenceLength) {
		return ErrInvalidInput
	}
	return nil
}

func (s Store) Get(parent context.Context, actor Actor, reservationID uuid.UUID) (Reservation, error) {
	if !actor.Valid() || s.Authorize == nil {
		return Reservation{}, ErrForbidden
	}
	if reservationID == uuid.Nil {
		return Reservation{}, ErrInvalidInput
	}
	if s.DB == nil {
		return Reservation{}, postgres.ErrTarget
	}
	op, cancel := correlation.OperationContext(parent, readTimeout)
	defer cancel()
	conn, err := s.acquire(op)
	if err != nil {
		return Reservation{}, err
	}
	defer conn.Release()
	start := time.Now()
	if err := s.Authorize(op, conn, actor, ActionRead, Reservation{}); err != nil {
		return Reservation{}, s.classifyAndObserve(op, "read", start, err)
	}
	res, err := queryReservationByID(op, conn, actor.TenantID, reservationID)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrNotFound
	}
	if err == nil {
		if authErr := s.Authorize(op, conn, actor, ActionRead, res); authErr != nil {
			if errors.Is(authErr, ErrForbidden) {
				err = ErrNotFound
			} else {
				err = authErr
			}
		}
	}
	if err := s.classifyAndObserve(op, "read", start, err); err != nil {
		return Reservation{}, err
	}
	return res, nil
}

func (s Store) acquire(ctx context.Context) (*pgxpool.Conn, error) {
	start := time.Now()
	conn, err := postgres.Acquire(ctx, s.DB, acquireTimeout)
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

func commandResult(ctx context.Context, err error) (string, error) {
	kind, cause := postgres.Classify(ctx, err)
	switch kind {
	case postgres.Canceled:
		return cause, context.Canceled
	case postgres.Timeout:
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return cause, errors.Join(ErrDependencyTimeout, context.DeadlineExceeded)
		}
		return cause, ErrDependencyTimeout
	case postgres.Unavailable:
		return cause, ErrDependencyUnavailable
	case postgres.Target:
		return cause, postgres.ErrTarget
	default:
	}
	switch {
	case err == nil:
		return cause, nil
	case errors.Is(err, idempotency.ErrUnresolved):
		return "unresolved", idempotency.ErrUnresolved
	case errors.Is(err, idempotency.ErrMismatch):
		return "mismatch", idempotency.ErrMismatch
	case errors.Is(err, ErrInvalidInput):
		return "invalid", ErrInvalidInput
	case errors.Is(err, ErrForbidden):
		return "denied", ErrForbidden
	case errors.Is(err, ErrNotFound):
		return "not_found", ErrNotFound
	case errors.Is(err, ErrUnavailable):
		return "unavailable", ErrUnavailable
	case errors.Is(err, ErrAlreadyConfirmed):
		return "already_confirmed", ErrAlreadyConfirmed
	case errors.Is(err, ErrAlreadyReleased):
		return "already_released", ErrAlreadyReleased
	}
	return cause, errQuery
}

func (s Store) classifyAndObserve(ctx context.Context, phase string, start time.Time, err error) error {
	cause, result := commandResult(ctx, err)
	s.observe(ctx, phase, time.Since(start), result, cause)
	return result
}

func (s Store) writeResult(ctx context.Context, phase string, start time.Time, err error) error {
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

func outcomeLabel(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		return "outcome_unknown"
	case errors.Is(err, ErrForbidden):
		return "denied"
	case errors.Is(err, idempotency.ErrMismatch):
		return "mismatch"
	case errors.Is(err, ErrInvalidInput):
		return "invalid"
	case errors.Is(err, ErrUnavailable), errors.Is(err, ErrAlreadyConfirmed), errors.Is(err, ErrAlreadyReleased):
		return "conflict"
	case errors.Is(err, postgres.ErrCommitAborted):
		return "aborted"
	case errors.Is(err, ErrNotFound):
		return "not_found"
	case errors.Is(err, ErrDependencyUnavailable), errors.Is(err, postgres.ErrTarget):
		return "unavailable"
	case errors.Is(err, ErrDependencyTimeout), errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	return "failed"
}

func (s Store) observe(ctx context.Context, phase string, elapsed time.Duration, result error, cause string) {
	if s.DB == nil {
		return
	}
	postgres.Observe(ctx, s.DB, "inventory postgres", phase, elapsed, outcomeLabel(result), cause)
}

func withOperationRef(parent context.Context, actor Actor, action Action, key uuid.UUID) context.Context {
	if correlation.OperationRef(parent) != "" {
		return parent
	}
	scope := idempotency.Scope{
		TenantID:    actor.TenantID.String(),
		PrincipalID: actor.PrincipalID.String(),
		Operation:   string(action),
		Key:         key.String(),
	}
	ref := scope.Ref()
	if !correlation.ValidOperationRef(ref) {
		return parent
	}
	ctx := correlation.WithOperationRef(parent, ref)
	return logx.ContextWithFields(ctx, logx.Field("op_ref", ref))
}
