package subscriber

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	js "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"example.com/backend/examples/inventory/internal/stock"
	v1 "example.com/backend/examples/payments/events/gen/events/payments/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/inbox/consume"
)

const (
	Stream          = "PAYMENTS"
	LogicalConsumer = "inventory.payment_outcome"
	DefaultDurable  = "INVENTORY_PAYMENT_OUTCOME"

	AccessSQL = `SELECT NOT pg_is_in_recovery()
		AND NOT current_setting('transaction_read_only')::boolean
		AND has_column_privilege('app.stock_item', 'tenant_id', 'SELECT')
		AND has_column_privilege('app.stock_item', 'sku', 'SELECT')
		AND has_column_privilege('app.stock_item', 'available', 'SELECT')
		AND has_column_privilege('app.stock_item', 'available', 'UPDATE')
		AND has_column_privilege('app.stock_reservation', 'tenant_id', 'SELECT')
		AND has_column_privilege('app.stock_reservation', 'reservation_id', 'SELECT')
		AND has_column_privilege('app.stock_reservation', 'order_id', 'SELECT')
		AND has_column_privilege('app.stock_reservation', 'principal_id', 'SELECT')
		AND has_column_privilege('app.stock_reservation', 'request_key', 'SELECT')
		AND has_column_privilege('app.stock_reservation', 'sku', 'SELECT')
		AND has_column_privilege('app.stock_reservation', 'quantity', 'SELECT')
		AND has_column_privilege('app.stock_reservation', 'created_at', 'SELECT')
		AND has_column_privilege('app.stock_reservation_decision', 'tenant_id', 'SELECT')
		AND has_column_privilege('app.stock_reservation_decision', 'reservation_id', 'SELECT')
		AND has_column_privilege('app.stock_reservation_decision', 'principal_id', 'SELECT')
		AND has_column_privilege('app.stock_reservation_decision', 'request_key', 'SELECT')
		AND has_column_privilege('app.stock_reservation_decision', 'outcome', 'SELECT')
		AND has_column_privilege('app.stock_reservation_decision', 'reason', 'SELECT')
		AND has_column_privilege('app.stock_reservation_decision', 'evidence_ref', 'SELECT')
		AND has_column_privilege('app.stock_reservation_decision', 'decided_at', 'SELECT')
		AND has_column_privilege('app.stock_reservation_decision', 'tenant_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'reservation_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'principal_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'request_key', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'outcome', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'reason', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'evidence_ref', 'INSERT')`
)

var (
	PaymentOutcome = event.Binding{
		Subject: "payments.outcome.v1",
		Source:  "urn:example:payments",
		Type:    "example.payments.outcome.v1",
		Schema:  "urn:example:payments:outcome:v1",
	}

	ErrConfig = errors.New("inventory_subscriber_config_invalid")
	ErrAccess = errors.New("inventory_subscriber_access_failed")
)

type Outcome struct {
	EventID       uuid.UUID
	TenantID      uuid.UUID
	PaymentID     uuid.UUID
	ReservationID uuid.UUID
	OrderID       uuid.UUID
	Outcome       stock.Outcome
	Reason        stock.Reason
	EvidenceRef   string
}

func ServicePrincipal(logicalConsumer string) uuid.UUID {
	if strings.TrimSpace(logicalConsumer) == "" {
		return uuid.Nil
	}
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("urn:example:inventory:subscriber:"+logicalConsumer))
}

func AuthorizePrincipal(principal uuid.UUID) stock.Authorizer {
	return func(_ context.Context, _ idempotency.RowQuerier, actor stock.Actor, action stock.Action, _ stock.Reservation) error {
		if principal == uuid.Nil || !actor.Valid() || actor.PrincipalID != principal {
			return stock.ErrForbidden
		}
		if action != stock.ActionConfirm && action != stock.ActionRelease {
			return stock.ErrForbidden
		}
		return nil
	}
}

func Decode(msg event.Message) (event.Identity, Outcome, error) {
	id, err := PaymentOutcome.Parse(msg)
	if err != nil {
		return event.Identity{}, Outcome{}, err
	}
	if id.Revision != 1 {
		return event.Identity{}, Outcome{}, inbox.ErrInvalid
	}
	eventID, ok := parseCanonicalUUID(id.ID)
	if !ok {
		return event.Identity{}, Outcome{}, inbox.ErrInvalid
	}
	var pb v1.PaymentOutcome
	if proto.Unmarshal(msg.Data, &pb) != nil {
		return event.Identity{}, Outcome{}, inbox.ErrInvalid
	}
	tenantID, okTenant := parseCanonicalUUID(pb.GetTenantId())
	paymentID, okPay := parseCanonicalUUID(pb.GetPaymentId())
	reservationID, okRes := parseCanonicalUUID(pb.GetReservationId())
	orderID, okOrder := parseCanonicalUUID(pb.GetOrderId())
	if !okTenant || !okPay || !okRes || !okOrder || id.Entity != pb.GetReservationId() {
		return event.Identity{}, Outcome{}, inbox.ErrInvalid
	}
	out := Outcome{
		EventID:       eventID,
		TenantID:      tenantID,
		PaymentID:     paymentID,
		ReservationID: reservationID,
		OrderID:       orderID,
		EvidenceRef:   "payment:" + paymentID.String() + ":" + eventID.String(),
	}
	evidence := pb.GetEvidenceSource()
	switch pb.GetStatus() {
	case v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_SUCCEEDED:
		if !isProviderEvidence(evidence) ||
			!cleanBounded(pb.GetProviderName(), 64) ||
			!cleanBounded(pb.GetProviderChargeId(), 256) ||
			pb.GetDeclineCode() != "" {
			return event.Identity{}, Outcome{}, inbox.ErrInvalid
		}
		out.Outcome = stock.OutcomeConfirmed
		out.Reason = stock.ReasonPaymentSettled
	case v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_DECLINED:
		if !cleanBounded(pb.GetDeclineCode(), 128) {
			return event.Identity{}, Outcome{}, inbox.ErrInvalid
		}
		switch {
		case isProviderEvidence(evidence):
			if !cleanBounded(pb.GetProviderName(), 64) || !cleanBounded(pb.GetProviderChargeId(), 256) {
				return event.Identity{}, Outcome{}, inbox.ErrInvalid
			}
			out.Reason = stock.ReasonPaymentDeclined
		case evidence == "pre_send_rejected" || evidence == "operator_asserted":
			if pb.GetProviderName() != "" || pb.GetProviderChargeId() != "" {
				return event.Identity{}, Outcome{}, inbox.ErrInvalid
			}
			out.Reason = stock.ReasonCancelledBeforePayment
		default:
			return event.Identity{}, Outcome{}, inbox.ErrInvalid
		}
		out.Outcome = stock.OutcomeReleased
	default:
		return event.Identity{}, Outcome{}, inbox.ErrInvalid
	}
	return id, out, nil
}

func NewApply(sagaPrincipal uuid.UUID, authorize stock.Authorizer) (inbox.Apply, error) {
	if sagaPrincipal == uuid.Nil || authorize == nil {
		return nil, ErrConfig
	}
	return inbox.Handle(Decode, func(ctx context.Context, tx pgx.Tx, _ inbox.Delivery, _ event.Identity, fact Outcome) error {
		actor := stock.Actor{TenantID: fact.TenantID, PrincipalID: sagaPrincipal}
		req := stock.DecisionRequest{
			ReservationID: fact.ReservationID,
			OrderID:       fact.OrderID,
			Key:           fact.EventID,
			Reason:        fact.Reason,
			EvidenceRef:   fact.EvidenceRef,
		}
		var err error
		if fact.Outcome == stock.OutcomeConfirmed {
			_, _, err = stock.ConfirmTx(ctx, tx, actor, req, authorize)
		} else {
			_, _, err = stock.ReleaseTx(ctx, tx, actor, req, authorize)
		}
		if err == nil {
			return nil
		}
		switch {
		case errors.Is(err, stock.ErrAlreadyConfirmed),
			errors.Is(err, stock.ErrAlreadyReleased),
			errors.Is(err, stock.ErrNotFound),
			errors.Is(err, stock.ErrForbidden),
			errors.Is(err, idempotency.ErrMismatch):
			return inbox.ErrConflict
		case errors.Is(err, stock.ErrInvalidInput):
			return inbox.ErrInvalid
		default:
			return err
		}
	}), nil
}

func NewMatch(sagaPrincipal uuid.UUID) (func(context.Context, pgx.Tx, inbox.Delivery) (bool, error), error) {
	if sagaPrincipal == uuid.Nil {
		return nil, ErrConfig
	}
	return func(ctx context.Context, tx pgx.Tx, d inbox.Delivery) (bool, error) {
		id, fact, err := Decode(d.Message)
		if err != nil {
			return false, err
		}
		found, err := inbox.Match(ctx, tx, d.LogicalConsumer, id)
		if err != nil {
			return false, err
		}
		var (
			orderID     uuid.UUID
			principalID *uuid.UUID
			requestKey  *uuid.UUID
			outcome     *string
			reason      *string
			evidenceRef *string
		)
		err = tx.QueryRow(ctx, `SELECT r.order_id, d.principal_id, d.request_key, d.outcome, d.reason, d.evidence_ref
			FROM app.stock_reservation r
			LEFT JOIN app.stock_reservation_decision d
			  ON d.tenant_id = r.tenant_id AND d.reservation_id = r.reservation_id
			WHERE r.tenant_id = $1 AND r.reservation_id = $2`,
			fact.TenantID, fact.ReservationID).
			Scan(&orderID, &principalID, &requestKey, &outcome, &reason, &evidenceRef)
		if errors.Is(err, pgx.ErrNoRows) {
			return false, inbox.ErrConflict
		}
		if err != nil {
			return false, err
		}
		if orderID != fact.OrderID {
			return false, inbox.ErrConflict
		}
		if !found {
			if outcome != nil {
				return false, inbox.ErrConflict
			}
			return false, nil
		}
		if principalID == nil || requestKey == nil || outcome == nil || reason == nil || evidenceRef == nil {
			return false, inbox.ErrConflict
		}
		if *principalID != sagaPrincipal || *requestKey != fact.EventID ||
			stock.Outcome(*outcome) != fact.Outcome || stock.Reason(*reason) != fact.Reason ||
			*evidenceRef != fact.EvidenceRef {
			return false, inbox.ErrConflict
		}
		return true, nil
	}, nil
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return ErrAccess
	}
	if _, err := inbox.NewSubscriber(ctx, pool); err != nil {
		return ErrAccess
	}
	return checkStockAccess(ctx, pool)
}

func checkStockAccess(ctx context.Context, pool *pgxpool.Pool) error {
	var ok bool
	err := pool.QueryRow(ctx, AccessSQL).Scan(&ok)
	if err != nil || !ok {
		return ErrAccess
	}
	return nil
}

func Run(
	ctx context.Context,
	pool *pgxpool.Pool,
	sub js.Consumer,
	logicalConsumer, generation string,
	sagaPrincipal uuid.UUID,
	authorize stock.Authorizer,
) error {
	if strings.TrimSpace(logicalConsumer) == "" || strings.TrimSpace(generation) == "" ||
		sagaPrincipal == uuid.Nil || authorize == nil || sub == nil {
		return ErrConfig
	}
	if pool == nil {
		return ErrAccess
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	runner, err := inbox.NewSubscriber(startup, pool)
	if err == nil {
		err = checkStockAccess(startup, pool)
	}
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return nil //nolint:nilerr // clean exit when parent context cancels startup
		}
		return ErrAccess
	}
	apply, err := NewApply(sagaPrincipal, authorize)
	if err != nil {
		return err
	}
	return runner.Run(ctx, sub, logicalConsumer, generation, apply)
}

func isProviderEvidence(s string) bool {
	return s == "provider_direct" || s == "provider_inquiry" || s == "operator_verified"
}

func parseCanonicalUUID(raw string) (uuid.UUID, bool) {
	id, err := uuid.Parse(raw)
	return id, err == nil && id != uuid.Nil && id.String() == raw
}

func cleanBounded(s string, maxLen int) bool {
	return s != "" && len(s) <= maxLen && strings.TrimSpace(s) == s &&
		utf8.ValidString(s) && strings.IndexFunc(s, unicode.IsControl) < 0
}
