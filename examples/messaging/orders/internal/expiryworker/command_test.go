package expiryworker

import (
	"testing"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/runtime"
)

func TestExampleConfig(t *testing.T) {
	var c jobs.Config
	if err := local.LoadWithOptional("../../etc/orders-jobs.yaml", &c); err != nil {
		t.Fatalf("load orders-jobs.yaml: %v", err)
	}
	if c.Postgres.Database != "orders" || c.Postgres.User != "orders_worker" || c.Telemetry != nil {
		t.Fatalf("unexpected orders-jobs.yaml config: %+v", c)
	}
}
