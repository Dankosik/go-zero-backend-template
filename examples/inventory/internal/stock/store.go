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

func (s Store) db() postgres.Observer {
	return postgres.Observer{
		Pool:     s.DB,
		Message:  "inventory postgres",
		MapError: mapStockError,
	}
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
	db := s.db()
	conn, err := db.Acquire(op, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return Reservation{}, err
	}
	defer conn.Release()
	start := time.Now()
	if err := s.Authorize(op, conn, actor, ActionRead, Reservation{}); err != nil {
		conn.Release()
		return Reservation{}, db.Observe(op, "read", start, err)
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
	conn.Release()
	if err := db.Observe(op, "read", start, err); err != nil {
		return Reservation{}, err
	}
	return res, nil
}

func mapStockError(ctx context.Context, err error) postgres.Result {
	kind, outcome, cause := postgres.TechnicalOutcome(ctx, err)
	switch kind {
	case postgres.Canceled:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: context.Canceled}
	case postgres.Timeout:
		mapped := ErrDependencyTimeout
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			mapped = errors.Join(ErrDependencyTimeout, context.DeadlineExceeded)
		}
		return postgres.Result{Outcome: outcome, Cause: cause, Err: mapped}
	case postgres.Unavailable:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: ErrDependencyUnavailable}
	case postgres.Target:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: postgres.ErrTarget}
	default:
	}
	switch {
	case errors.Is(err, idempotency.ErrUnresolved):
		return postgres.Result{Outcome: "outcome_unknown", Cause: "unresolved", Err: idempotency.ErrUnresolved}
	case errors.Is(err, idempotency.ErrMismatch):
		return postgres.Result{Outcome: "mismatch", Cause: "mismatch", Err: idempotency.ErrMismatch}
	case errors.Is(err, ErrInvalidInput):
		return postgres.Result{Outcome: "invalid", Cause: "invalid", Err: ErrInvalidInput}
	case errors.Is(err, ErrForbidden):
		return postgres.Result{Outcome: "denied", Cause: "denied", Err: ErrForbidden}
	case errors.Is(err, ErrNotFound):
		return postgres.Result{Outcome: "not_found", Cause: "not_found", Err: ErrNotFound}
	case errors.Is(err, ErrUnavailable):
		return postgres.Result{Outcome: "conflict", Cause: "unavailable", Err: ErrUnavailable}
	case errors.Is(err, ErrAlreadyConfirmed):
		return postgres.Result{Outcome: "conflict", Cause: "already_confirmed", Err: ErrAlreadyConfirmed}
	case errors.Is(err, ErrAlreadyReleased):
		return postgres.Result{Outcome: "conflict", Cause: "already_released", Err: ErrAlreadyReleased}
	default:
		return postgres.Result{Outcome: "failed", Cause: cause, Err: errQuery}
	}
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
