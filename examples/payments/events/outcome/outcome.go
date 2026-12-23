package outcome

import (
	"context"
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	"example.com/backend/examples/payments/events/contract"
	v1 "example.com/backend/examples/payments/events/gen/events/payments/v1"
	"example.com/backend/examples/payments/provider"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
)

const AccessSQL = "SELECT " + enqueue.InsertAccess + `
	AND has_column_privilege('app.outbox_publication', 'job_id', 'INSERT')
	AND has_column_privilege('app.outbox_publication', 'event_id', 'INSERT')
	AND has_column_privilege('app.outbox_publication', 'binding', 'INSERT')`

var ErrInvalid = errors.New("payment_outcome_invalid")

func Routes() outbox.Routes {
	return outbox.Routes{contract.Outcome: contract.Stream}
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if err := payworker.CheckFactAccess(ctx, pool); err != nil {
		return err
	}
	var ok bool
	err := pool.QueryRow(ctx, AccessSQL).Scan(&ok)
	if err != nil || !ok {
		return enqueue.ErrAccess
	}
	return nil
}

func Encode(o payworker.Outcome) (event.Message, error) {
	if !validUUID(o.EventID) || !validUUID(o.TenantID) || !validUUID(o.PaymentID) ||
		!validUUID(o.ReservationID) || !validUUID(o.OrderID) || o.DecidedAt.IsZero() {
		return event.Message{}, ErrInvalid
	}
	var status v1.PaymentOutcomeStatus
	switch o.Status {
	case provider.StatusSucceeded:
		if !validProviderEvidence(o.EvidenceSource) || !provider.ValidNameForOutcome(o.ProviderName) ||
			!cleanBounded(o.ProviderChargeID, 256) || o.DeclineCode != "" {
			return event.Message{}, ErrInvalid
		}
		status = v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_SUCCEEDED
	case provider.StatusDeclined:
		if !cleanBounded(o.DeclineCode, 128) {
			return event.Message{}, ErrInvalid
		}
		switch {
		case validProviderEvidence(o.EvidenceSource):
			if !provider.ValidNameForOutcome(o.ProviderName) || !cleanBounded(o.ProviderChargeID, 256) {
				return event.Message{}, ErrInvalid
			}
		case o.EvidenceSource == payworker.EvidencePreSendRejected || o.EvidenceSource == payworker.EvidenceOperatorAsserted:
			if o.ProviderName != "" || o.ProviderChargeID != "" {
				return event.Message{}, ErrInvalid
			}
		default:
			return event.Message{}, ErrInvalid
		}
		status = v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_DECLINED
	default:
		return event.Message{}, ErrInvalid
	}
	data, err := proto.Marshal(&v1.PaymentOutcome{
		TenantId:         o.TenantID,
		PaymentId:        o.PaymentID,
		ReservationId:    o.ReservationID,
		OrderId:          o.OrderID,
		Status:           status,
		EvidenceSource:   o.EvidenceSource,
		ProviderName:     o.ProviderName,
		ProviderChargeId: o.ProviderChargeID,
		DeclineCode:      o.DeclineCode,
	})
	if err != nil {
		return event.Message{}, err
	}
	msg, err := contract.Outcome.Encode(o.EventID, o.ReservationID, 1, o.DecidedAt, data)
	if errors.Is(err, event.ErrInvalid) {
		return event.Message{}, ErrInvalid
	}
	return msg, err
}

func NewOnSettledTx() (payworker.OnSettledTx, error) {
	inserter, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	routes := Routes()
	return func(ctx context.Context, tx pgx.Tx, o payworker.Outcome) error {
		msg, err := Encode(o)
		if err != nil {
			return err
		}
		if err := payworker.RecordFactTx(ctx, tx, o); err != nil {
			return err
		}
		_, err = routes.Record(ctx, tx, inserter, msg)
		return err
	}, nil
}

func validProviderEvidence(s string) bool {
	return s == payworker.EvidenceProviderDirect ||
		s == payworker.EvidenceProviderInquiry ||
		s == payworker.EvidenceOperatorVerified
}

func validUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}

func cleanBounded(s string, maxLen int) bool {
	return s != "" && len(s) <= maxLen && strings.TrimSpace(s) == s &&
		utf8.ValidString(s) && strings.IndexFunc(s, unicode.IsControl) < 0
}
