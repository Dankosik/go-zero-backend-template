package payenqueue_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/internal/platform/jobs"
)

func TestSpecValidation(t *testing.T) {
	valid := payenqueue.Spec{
		TenantID:      "10000000-0000-4000-8000-000000000001",
		PrincipalID:   "10000000-0000-4000-8000-000000000002",
		ReservationID: "10000000-0000-4000-8000-0000000000ab",
		OrderID:       "10000000-0000-4000-8000-0000000000cd",
		AmountMinor:   1500,
		Currency:      "USD",
		PaymentToken:  "tok_synth_ok",
		PayBy:         time.Now().UTC().Add(time.Hour),
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid spec failed: %v", err)
	}
	withID := valid
	withID.PaymentID = "10000000-0000-7000-8000-000000000004"
	if err := withID.Validate(); err != nil {
		t.Fatalf("valid spec with explicit payment_id and order_id failed: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(*payenqueue.Spec)
	}{
		{"bad_payment_id", func(s *payenqueue.Spec) { s.PaymentID = "not-a-uuid" }},
		{"missing_order_id", func(s *payenqueue.Spec) { s.OrderID = "" }},
		{"bad_order_id", func(s *payenqueue.Spec) { s.OrderID = "not-a-uuid" }},
		{"nil_order_id", func(s *payenqueue.Spec) { s.OrderID = "00000000-0000-0000-0000-000000000000" }},
		{"nil_tenant", func(s *payenqueue.Spec) { s.TenantID = "00000000-0000-0000-0000-000000000000" }},
		{"uppercase_reservation", func(s *payenqueue.Spec) { s.ReservationID = strings.ToUpper(s.ReservationID) }},
		{"zero_amount", func(s *payenqueue.Spec) { s.AmountMinor = 0 }},
		{"negative_amount", func(s *payenqueue.Spec) { s.AmountMinor = -10 }},
		{"lowercase_currency", func(s *payenqueue.Spec) { s.Currency = "usd" }},
		{"short_currency", func(s *payenqueue.Spec) { s.Currency = "US" }},
		{"control_token", func(s *payenqueue.Spec) { s.PaymentToken = "tok\nbad" }},
		{"spaced_token", func(s *payenqueue.Spec) { s.PaymentToken = " tok_synth_ok" }},
		{"zero_pay_by", func(s *payenqueue.Spec) { s.PayBy = time.Time{} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := valid
			tc.mutate(&s)
			if err := s.Validate(); !errors.Is(err, payenqueue.ErrInvalid) {
				t.Fatalf("got %v, want ErrInvalid", err)
			}
		})
	}
}

func TestReasonErrorsImplementJobReason(t *testing.T) {
	sentinels := []error{
		payenqueue.ErrRejected,
		payenqueue.ErrAuthOrConfig,
		payenqueue.ErrRateLimited,
		payenqueue.ErrProviderUnavailable,
		payenqueue.ErrUnconfirmed,
		payenqueue.ErrInvalidReply,
		payenqueue.ErrConcurrent,
		payenqueue.ErrConflict,
		payenqueue.ErrProcessing,
		payenqueue.ErrNotFound,
		payenqueue.ErrInFlight,
		payenqueue.ErrDeclined,
		payenqueue.ErrReconciliationRequired,
		payenqueue.ErrSourceUnavailable,
	}
	for _, err := range sentinels {
		var re jobs.ReasonError
		ok := errors.As(err, &re)
		if !ok || re.JobReason() == "" || re.JobReason() != err.Error() {
			t.Fatalf("sentinel %v does not satisfy jobs.ReasonError cleanly", err)
		}
	}
}
