package outcome_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"example.com/backend/examples/payments/events/contract"
	v1 "example.com/backend/examples/payments/events/gen/events/payments/v1"
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/examples/payments/provider"
	payworker "example.com/backend/examples/payments/worker"
)

func validSucceededOutcome() payworker.Outcome {
	return payworker.Outcome{
		EventID:          uuid.Must(uuid.NewV7()).String(),
		TenantID:         uuid.Must(uuid.NewV7()).String(),
		PaymentID:        uuid.Must(uuid.NewV7()).String(),
		ReservationID:    uuid.Must(uuid.NewV7()).String(),
		OrderID:          uuid.Must(uuid.NewV7()).String(),
		Status:           provider.StatusSucceeded,
		ProviderName:     "simpay",
		ProviderChargeID: "chg_000001",
		EvidenceSource:   payworker.EvidenceProviderDirect,
		DecidedAt:        time.Date(2026, 12, 22, 10, 0, 0, 123456000, time.UTC),
	}
}

func validDeclinedOutcome() payworker.Outcome {
	return payworker.Outcome{
		EventID:          uuid.Must(uuid.NewV7()).String(),
		TenantID:         uuid.Must(uuid.NewV7()).String(),
		PaymentID:        uuid.Must(uuid.NewV7()).String(),
		ReservationID:    uuid.Must(uuid.NewV7()).String(),
		OrderID:          uuid.Must(uuid.NewV7()).String(),
		Status:           provider.StatusDeclined,
		ProviderName:     "simpay",
		ProviderChargeID: "chg_000002",
		DeclineCode:      "insufficient_funds",
		EvidenceSource:   payworker.EvidenceProviderInquiry,
		DecidedAt:        time.Date(2026, 12, 22, 10, 1, 0, 0, time.UTC),
	}
}

func TestEncodeRoundTrip(t *testing.T) {
	t.Run("succeeded", func(t *testing.T) {
		in := validSucceededOutcome()
		in.ProviderName = strings.Repeat("x", 64)
		msg, err := outcome.Encode(in)
		if err != nil {
			t.Fatalf("Encode succeeded failed: %v", err)
		}
		id, err := contract.Outcome.Parse(msg)
		if err != nil {
			t.Fatalf("Parse failed: %v", err)
		}
		if id.ID != in.EventID || id.Entity != in.ReservationID || id.Revision != 1 ||
			id.TimeRaw != in.DecidedAt.UTC().Truncate(time.Microsecond).Format("2006-01-02T15:04:05.000000Z") {
			t.Fatalf("unexpected identity: %+v", id)
		}
		var pb v1.PaymentOutcome
		if err := proto.Unmarshal(msg.Data, &pb); err != nil {
			t.Fatalf("proto.Unmarshal failed: %v", err)
		}
		if pb.GetTenantId() != in.TenantID || pb.GetPaymentId() != in.PaymentID ||
			pb.GetReservationId() != in.ReservationID || pb.GetOrderId() != in.OrderID ||
			pb.GetStatus() != v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_SUCCEEDED ||
			pb.GetEvidenceSource() != in.EvidenceSource ||
			pb.GetProviderName() != in.ProviderName ||
			pb.GetProviderChargeId() != in.ProviderChargeID ||
			pb.GetDeclineCode() != "" {
			t.Fatalf("unexpected payload: %+v", &pb)
		}
	})

	t.Run("declined_provider_and_pre_send", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			in   payworker.Outcome
		}{
			{name: "provider_inquiry", in: validDeclinedOutcome()},
			{
				name: "pre_send_rejected",
				in: payworker.Outcome{
					EventID:        uuid.Must(uuid.NewV7()).String(),
					TenantID:       uuid.Must(uuid.NewV7()).String(),
					PaymentID:      uuid.Must(uuid.NewV7()).String(),
					ReservationID:  uuid.Must(uuid.NewV7()).String(),
					OrderID:        uuid.Must(uuid.NewV7()).String(),
					Status:         provider.StatusDeclined,
					DeclineCode:    "expired_before_dispatch",
					EvidenceSource: payworker.EvidencePreSendRejected,
					DecidedAt:      time.Date(2026, 12, 22, 10, 2, 0, 0, time.UTC),
				},
			},
			{
				name: "operator_asserted",
				in: payworker.Outcome{
					EventID:        uuid.Must(uuid.NewV7()).String(),
					TenantID:       uuid.Must(uuid.NewV7()).String(),
					PaymentID:      uuid.Must(uuid.NewV7()).String(),
					ReservationID:  uuid.Must(uuid.NewV7()).String(),
					OrderID:        uuid.Must(uuid.NewV7()).String(),
					Status:         provider.StatusDeclined,
					DeclineCode:    "cancelled_before_payment",
					EvidenceSource: payworker.EvidenceOperatorAsserted,
					DecidedAt:      time.Date(2026, 12, 22, 10, 3, 0, 0, time.UTC),
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				msg, err := outcome.Encode(tc.in)
				if err != nil {
					t.Fatalf("Encode(%s) failed: %v", tc.name, err)
				}
				id, err := contract.Outcome.Parse(msg)
				if err != nil {
					t.Fatalf("Parse(%s) failed: %v", tc.name, err)
				}
				if id.ID != tc.in.EventID || id.Entity != tc.in.ReservationID || id.Revision != 1 ||
					id.TimeRaw != tc.in.DecidedAt.UTC().Truncate(time.Microsecond).Format("2006-01-02T15:04:05.000000Z") {
					t.Fatalf("unexpected identity: %+v", id)
				}
				var pb v1.PaymentOutcome
				if err := proto.Unmarshal(msg.Data, &pb); err != nil {
					t.Fatalf("proto.Unmarshal failed: %v", err)
				}
				if pb.GetStatus() != v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_DECLINED ||
					pb.GetDeclineCode() != tc.in.DeclineCode ||
					pb.GetEvidenceSource() != tc.in.EvidenceSource ||
					pb.GetProviderChargeId() != tc.in.ProviderChargeID {
					t.Fatalf("unexpected payload: %+v", &pb)
				}
			})
		}
	})
}

func TestEncodeRejectsInvalidOutcomes(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*payworker.Outcome)
		base   func() payworker.Outcome
	}{
		{"missing_order_id", func(o *payworker.Outcome) { o.OrderID = "" }, validSucceededOutcome},
		{"invalid_tenant_id", func(o *payworker.Outcome) { o.TenantID = "not-a-uuid" }, validSucceededOutcome},
		{"invalid_payment_id", func(o *payworker.Outcome) { o.PaymentID = uuid.Nil.String() }, validSucceededOutcome},
		{"nil_uuid_reservation", func(o *payworker.Outcome) { o.ReservationID = uuid.Nil.String() }, validSucceededOutcome},
		{"uppercase_uuid_event", func(o *payworker.Outcome) { o.EventID = "019FF8C0-7248-795E-8260-53BEC31E66A1" }, validSucceededOutcome},
		{"non_v7_event_id", func(o *payworker.Outcome) { o.EventID = uuid.New().String() }, validSucceededOutcome},
		{"zero_decided_at", func(o *payworker.Outcome) { o.DecidedAt = time.Time{} }, validSucceededOutcome},
		{"processing_status", func(o *payworker.Outcome) { o.Status = provider.StatusProcessing }, validSucceededOutcome},
		{"succeeded_missing_charge_id", func(o *payworker.Outcome) { o.ProviderChargeID = "" }, validSucceededOutcome},
		{"succeeded_missing_provider_name", func(o *payworker.Outcome) { o.ProviderName = "" }, validSucceededOutcome},
		{"succeeded_long_provider_name", func(o *payworker.Outcome) { o.ProviderName = strings.Repeat("x", 65) }, validSucceededOutcome},
		{"succeeded_with_decline_code", func(o *payworker.Outcome) { o.DeclineCode = "x" }, validSucceededOutcome},
		{"succeeded_pre_send_evidence", func(o *payworker.Outcome) { o.EvidenceSource = payworker.EvidencePreSendRejected }, validSucceededOutcome},
		{"succeeded_operator_asserted", func(o *payworker.Outcome) { o.EvidenceSource = payworker.EvidenceOperatorAsserted }, validSucceededOutcome},
		{"declined_missing_code", func(o *payworker.Outcome) { o.DeclineCode = "" }, validDeclinedOutcome},
		{"declined_provider_missing_charge", func(o *payworker.Outcome) { o.ProviderChargeID = "" }, validDeclinedOutcome},
		{"declined_provider_missing_name", func(o *payworker.Outcome) { o.ProviderName = "" }, validDeclinedOutcome},
		{"declined_pre_send_provider_name_only", func(o *payworker.Outcome) {
			o.EvidenceSource = payworker.EvidencePreSendRejected
			o.ProviderChargeID = ""
		}, validDeclinedOutcome},
		{"declined_pre_send_charge_id_only", func(o *payworker.Outcome) {
			o.EvidenceSource = payworker.EvidencePreSendRejected
			o.ProviderName = ""
		}, validDeclinedOutcome},
		{"declined_operator_asserted_provider_name_only", func(o *payworker.Outcome) {
			o.EvidenceSource = payworker.EvidenceOperatorAsserted
			o.ProviderChargeID = ""
		}, validDeclinedOutcome},
		{"declined_operator_asserted_charge_id_only", func(o *payworker.Outcome) {
			o.EvidenceSource = payworker.EvidenceOperatorAsserted
			o.ProviderName = ""
		}, validDeclinedOutcome},
		{"declined_unknown_evidence", func(o *payworker.Outcome) { o.EvidenceSource = "manual" }, validDeclinedOutcome},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := tc.base()
			tc.mutate(&in)
			if _, err := outcome.Encode(in); !errors.Is(err, outcome.ErrInvalid) {
				t.Fatalf("Encode(%s) = %v, want ErrInvalid", tc.name, err)
			}
		})
	}
}
