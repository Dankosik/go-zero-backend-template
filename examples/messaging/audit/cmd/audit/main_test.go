package main

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

func TestExampleConfig(t *testing.T) {
	var c config
	if err := local.LoadWithOptional("../../etc/audit.yaml", &c); err != nil {
		t.Fatalf("load audit.yaml: %v", err)
	}
	if c.LogicalConsumer != "audit.order_drafted" || c.Durable != "AUDIT_ORDER_DRAFTED" || c.Generation != "g1" {
		t.Fatalf("incomplete audit config: %+v", c)
	}
}

func TestRunRejectsInvalidConfigAndPreservesCancellation(t *testing.T) {
	if err := run(t.Context(), config{}); !errors.Is(err, runner.ErrConfig) {
		t.Fatalf("empty config = %v, want runner.ErrConfig", err)
	}
	valid := config{LogicalConsumer: "audit.order_drafted", Durable: "AUDIT_ORDER_DRAFTED", Generation: "g1"}
	if err := run(t.Context(), valid); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("missing postgres config = %v, want postgres.ErrConfig", err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(canceled, valid); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled startup = %v, want context.Canceled", err)
	}
}
