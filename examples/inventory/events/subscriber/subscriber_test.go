package subscriber_test

import (
	"errors"
	"strings"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"

	"example.com/backend/examples/inventory/events/subscriber"
	"example.com/backend/examples/inventory/internal/stock"
	v1 "example.com/backend/examples/payments/events/gen/events/payments/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
)

func encodeTestOutcome(t *testing.T, eventID string, pb *v1.PaymentOutcome) event.Message {
	t.Helper()
	data, err := proto.Marshal(pb)
	if err != nil {
		t.Fatal(err)
	}
	msg, err := subscriber.PaymentOutcome.Encode(eventID, pb.GetReservationId(), 1, time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC), data)
	if err != nil {
		t.Fatal(err)
	}
	return msg
}

func validSucceededProto() *v1.PaymentOutcome {
	return &v1.PaymentOutcome{
		TenantId:         uuid.NewV7().String(),
		PaymentId:        uuid.NewV7().String(),
		ReservationId:    uuid.NewV7().String(),
		OrderId:          uuid.NewV7().String(),
		Status:           v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_SUCCEEDED,
		EvidenceSource:   "provider_direct",
		ProviderName:     "simpay",
		ProviderChargeId: "chg_000001",
	}
}

func validDeclinedProto() *v1.PaymentOutcome {
	return &v1.PaymentOutcome{
		TenantId:         uuid.NewV7().String(),
		PaymentId:        uuid.NewV7().String(),
		ReservationId:    uuid.NewV7().String(),
		OrderId:          uuid.NewV7().String(),
		Status:           v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_DECLINED,
		EvidenceSource:   "provider_inquiry",
		ProviderName:     "simpay",
		ProviderChargeId: "chg_000002",
		DeclineCode:      "insufficient_funds",
	}
}

func TestDecodeAcceptsValidOutcomes(t *testing.T) {
	t.Run("succeeded", func(t *testing.T) {
		eventID := uuid.NewV7().String()
		pb := validSucceededProto()
		id, out, err := subscriber.Decode(encodeTestOutcome(t, eventID, pb))
		if err != nil {
			t.Fatalf("Decode succeeded failed: %v", err)
		}
		if id.ID != eventID || out.ReservationID.String() != pb.GetReservationId() ||
			out.OrderID.String() != pb.GetOrderId() || out.TenantID.String() != pb.GetTenantId() ||
			out.PaymentID.String() != pb.GetPaymentId() || out.Outcome != stock.OutcomeConfirmed ||
			out.Reason != stock.ReasonPaymentSettled || out.EvidenceRef != "payment:"+pb.GetPaymentId()+":"+eventID {
			t.Fatalf("unexpected decoded outcome: id=%+v out=%+v", id, out)
		}
	})

	t.Run("declined_provider_and_pre_send", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			evidence   string
			provName   string
			chargeID   string
			wantReason stock.Reason
		}{
			{"provider_direct", "provider_direct", "simpay", "chg_1", stock.ReasonPaymentDeclined},
			{"provider_inquiry", "provider_inquiry", "simpay", "chg_2", stock.ReasonPaymentDeclined},
			{"operator_verified", "operator_verified", "simpay", "chg_3", stock.ReasonPaymentDeclined},
			{"pre_send_rejected", "pre_send_rejected", "", "", stock.ReasonCancelledBeforePayment},
			{"operator_asserted", "operator_asserted", "", "", stock.ReasonCancelledBeforePayment},
		} {
			t.Run(tc.name, func(t *testing.T) {
				eventID := uuid.NewV7().String()
				pb := validDeclinedProto()
				pb.EvidenceSource = tc.evidence
				pb.ProviderName = tc.provName
				pb.ProviderChargeId = tc.chargeID
				_, out, err := subscriber.Decode(encodeTestOutcome(t, eventID, pb))
				if err != nil {
					t.Fatalf("Decode(%s) failed: %v", tc.name, err)
				}
				if out.Outcome != stock.OutcomeReleased || out.Reason != tc.wantReason ||
					out.EvidenceRef != "payment:"+pb.GetPaymentId()+":"+eventID {
					t.Fatalf("unexpected declined outcome: %+v", out)
				}
			})
		}
	})
}

func TestDecodeRejectsInvalidPayloadsAndEnvelopes(t *testing.T) {
	eventID := uuid.NewV7().String()
	pb := validSucceededProto()
	data, err := proto.Marshal(pb)
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name    string
		entity  string
		rev     int64
		payload []byte
	}{
		{"wrong_entity_subject", uuid.NewV7().String(), 1, data},
		{"wrong_revision", pb.GetReservationId(), 2, data},
		{"corrupt_proto", pb.GetReservationId(), 1, []byte{0xff, 0xff, 0xff}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg, err := subscriber.PaymentOutcome.Encode(eventID, tc.entity, tc.rev, time.Now().UTC(), tc.payload)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := subscriber.Decode(msg); !errors.Is(err, inbox.ErrInvalid) {
				t.Fatalf("Decode(%s) = %v, want ErrInvalid", tc.name, err)
			}
		})
	}

	cases := []struct {
		name   string
		base   func() *v1.PaymentOutcome
		mutate func(*v1.PaymentOutcome)
	}{
		{"missing_order_id", validSucceededProto, func(p *v1.PaymentOutcome) { p.OrderId = "" }},
		{"nil_tenant_id", validSucceededProto, func(p *v1.PaymentOutcome) { p.TenantId = uuid.Nil().String() }},
		{"invalid_payment_id", validSucceededProto, func(p *v1.PaymentOutcome) { p.PaymentId = "not-a-uuid" }},
		{"nil_reservation_id", validSucceededProto, func(p *v1.PaymentOutcome) { p.ReservationId = uuid.Nil().String() }},
		{"unspecified_status", validSucceededProto, func(p *v1.PaymentOutcome) { p.Status = v1.PaymentOutcomeStatus_PAYMENT_OUTCOME_STATUS_UNSPECIFIED }},
		{"succeeded_pre_send", validSucceededProto, func(p *v1.PaymentOutcome) { p.EvidenceSource = "pre_send_rejected" }},
		{"succeeded_missing_charge", validSucceededProto, func(p *v1.PaymentOutcome) { p.ProviderChargeId = "" }},
		{"succeeded_missing_provider_name", validSucceededProto, func(p *v1.PaymentOutcome) { p.ProviderName = "" }},
		{"succeeded_provider_name_control_char", validSucceededProto, func(p *v1.PaymentOutcome) { p.ProviderName = "sim\npay" }},
		{"succeeded_provider_name_nul", validSucceededProto, func(p *v1.PaymentOutcome) { p.ProviderName = "sim\x00pay" }},
		{"succeeded_provider_name_padded", validSucceededProto, func(p *v1.PaymentOutcome) { p.ProviderName = " simpay" }},
		{"succeeded_provider_name_too_long", validSucceededProto, func(p *v1.PaymentOutcome) { p.ProviderName = strings.Repeat("p", 65) }},
		{"succeeded_charge_control_char", validSucceededProto, func(p *v1.PaymentOutcome) { p.ProviderChargeId = "chg\t1" }},
		{"succeeded_charge_padded", validSucceededProto, func(p *v1.PaymentOutcome) { p.ProviderChargeId = "chg_1 " }},
		{"succeeded_charge_too_long", validSucceededProto, func(p *v1.PaymentOutcome) { p.ProviderChargeId = strings.Repeat("c", 257) }},
		{"succeeded_with_decline_code", validSucceededProto, func(p *v1.PaymentOutcome) { p.DeclineCode = "x" }},
		{"declined_missing_code", validDeclinedProto, func(p *v1.PaymentOutcome) { p.DeclineCode = "" }},
		{"declined_code_control_char", validDeclinedProto, func(p *v1.PaymentOutcome) { p.DeclineCode = "bad\r\ncode" }},
		{"declined_code_padded", validDeclinedProto, func(p *v1.PaymentOutcome) { p.DeclineCode = "insufficient_funds " }},
		{"declined_code_too_long", validDeclinedProto, func(p *v1.PaymentOutcome) { p.DeclineCode = strings.Repeat("d", 129) }},
		{"declined_provider_missing_charge", validDeclinedProto, func(p *v1.PaymentOutcome) { p.ProviderChargeId = "" }},
		{"declined_provider_missing_name", validDeclinedProto, func(p *v1.PaymentOutcome) { p.ProviderName = "" }},
		{"declined_provider_name_control_char", validDeclinedProto, func(p *v1.PaymentOutcome) { p.ProviderName = "sim\x1fpay" }},
		{"declined_provider_name_too_long", validDeclinedProto, func(p *v1.PaymentOutcome) { p.ProviderName = strings.Repeat("p", 65) }},
		{"declined_charge_control_char", validDeclinedProto, func(p *v1.PaymentOutcome) { p.ProviderChargeId = "chg_\x7f1" }},
		{"declined_charge_too_long", validDeclinedProto, func(p *v1.PaymentOutcome) { p.ProviderChargeId = strings.Repeat("c", 257) }},
		{"declined_pre_send_provider_name", validDeclinedProto, func(p *v1.PaymentOutcome) { p.EvidenceSource, p.ProviderChargeId = "pre_send_rejected", "" }},
		{"declined_operator_asserted_charge_id", validDeclinedProto, func(p *v1.PaymentOutcome) { p.EvidenceSource, p.ProviderName = "operator_asserted", "" }},
		{"declined_unknown_evidence", validDeclinedProto, func(p *v1.PaymentOutcome) { p.EvidenceSource = "timeout" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := tc.base()
			tc.mutate(in)
			msg := encodeTestOutcome(t, uuid.NewV7().String(), in)
			if _, _, err := subscriber.Decode(msg); !errors.Is(err, inbox.ErrInvalid) {
				t.Fatalf("Decode(%s) = %v, want ErrInvalid", tc.name, err)
			}
		})
	}
}

func TestConstructorsAndAuthorizerFailClosed(t *testing.T) {
	if subscriber.ServicePrincipal("") != uuid.Nil() || subscriber.ServicePrincipal("   ") != uuid.Nil() {
		t.Fatal("blank logical consumer produced non-nil service principal")
	}
	p := subscriber.ServicePrincipal(subscriber.LogicalConsumer)
	if p != uuid.MustParse("5398f6be-e70f-8df7-b275-fa47a31f9364") {
		t.Fatalf("unexpected service principal: %v", p)
	}
	historical := subscriber.ServicePrincipal(subscriber.LogicalConsumer + " ")
	if historical != uuid.MustParse("119091d4-52e3-8059-ad14-1681a15634e4") {
		t.Fatalf("unexpected historical service principal: %v", historical)
	}
	if _, err := subscriber.NewApply(uuid.Nil(), subscriber.AuthorizePrincipal(p)); !errors.Is(err, subscriber.ErrConfig) {
		t.Fatalf("NewApply nil principal = %v, want ErrConfig", err)
	}
	if _, err := subscriber.NewApply(p, nil); !errors.Is(err, subscriber.ErrConfig) {
		t.Fatalf("NewApply nil authorizer = %v, want ErrConfig", err)
	}
	if _, err := subscriber.NewMatch(uuid.Nil()); !errors.Is(err, subscriber.ErrConfig) {
		t.Fatalf("NewMatch nil principal = %v, want ErrConfig", err)
	}
	if _, err := subscriber.NewConsumerApply(""); !errors.Is(err, subscriber.ErrConfig) {
		t.Fatalf("NewConsumerApply empty = %v, want ErrConfig", err)
	}
	if _, err := subscriber.NewConsumerApply("   "); !errors.Is(err, subscriber.ErrConfig) {
		t.Fatalf("NewConsumerApply whitespace = %v, want ErrConfig", err)
	}
	for _, consumer := range []string{subscriber.LogicalConsumer, subscriber.LogicalConsumer + " "} {
		if apply, err := subscriber.NewConsumerApply(consumer); err != nil || apply == nil {
			t.Fatalf("NewConsumerApply(%q) = (%v, %v), want non-nil apply", consumer, apply, err)
		}
	}
	auth := subscriber.AuthorizePrincipal(p)
	tenant := uuid.NewV7()
	allowed := stock.Actor{TenantID: tenant, PrincipalID: p}
	other := stock.Actor{TenantID: tenant, PrincipalID: historical}
	if err := auth(t.Context(), nil, allowed, stock.ActionConfirm, stock.Reservation{}); err != nil {
		t.Fatalf("confirm denied for saga principal: %v", err)
	}
	if err := auth(t.Context(), nil, allowed, stock.ActionRelease, stock.Reservation{}); err != nil {
		t.Fatalf("release denied for saga principal: %v", err)
	}
	for _, action := range []stock.Action{stock.ActionReserve, stock.ActionRead} {
		if err := auth(t.Context(), nil, allowed, action, stock.Reservation{}); !errors.Is(err, stock.ErrForbidden) {
			t.Fatalf("action %s allowed for saga principal: %v", action, err)
		}
	}
	if err := auth(t.Context(), nil, other, stock.ActionRelease, stock.Reservation{}); !errors.Is(err, stock.ErrForbidden) {
		t.Fatalf("release allowed for another consumer's principal: %v", err)
	}
}
