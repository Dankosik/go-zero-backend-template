package main

import (
	"errors"
	"testing"

	"github.com/riverqueue/river/rivertype"

	payenqueue "example.com/backend/examples/payments/enqueue"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/runtime"
)

func TestWorkerConfigLoadsExampleYAML(t *testing.T) {
	var cfg Config
	if err := local.LoadWithOptional("worker.yaml", &cfg); err != nil {
		t.Fatalf("worker.yaml failed to load: %v", err)
	}
	if cfg.Postgres.Database != "payments" || cfg.Postgres.User != "payments_worker" ||
		cfg.Provider.ProviderName != "simpay" || cfg.Provider.MaxWorkers != 2 {
		t.Fatalf("unexpected worker.yaml config: %+v", cfg)
	}
}

func TestPrepareSagaPaymentRejectsLegacyMissingOrderID(t *testing.T) {
	if _, err := prepareSagaPayment(t.Context(), nil, payworker.Payment{PaymentToken: "tok_legacy"}); err == nil {
		t.Fatal("expected missing order_id to cancel job")
	} else {
		var cancelErr *rivertype.JobCancelError
		if !errors.As(err, &cancelErr) || !errors.Is(err, payenqueue.ErrReconciliationRequired) {
			t.Fatalf("missing order_id err = %v, want JobCancel(ErrReconciliationRequired)", err)
		}
	}

	declined, err := prepareSagaPayment(t.Context(), nil, payworker.Payment{OrderID: "01950000-0000-7000-8000-000000000001"})
	if err != nil || declined.Eligible || declined.DeclineCode != "payment_token_missing" {
		t.Fatalf("missing token got prepared=%+v err=%v", declined, err)
	}

	ready, err := prepareSagaPayment(t.Context(), nil, payworker.Payment{
		OrderID:      "01950000-0000-7000-8000-000000000001",
		PaymentToken: "tok_synth_ok",
	})
	if err != nil || !ready.Eligible || ready.PaymentToken != "tok_synth_ok" {
		t.Fatalf("valid payment got prepared=%+v err=%v", ready, err)
	}
}
