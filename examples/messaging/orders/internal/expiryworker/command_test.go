package expiryworker

import (
	"testing"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
)

func TestExampleConfig(t *testing.T) {
	var c struct {
		Postgres  postgres.Config
		Telemetry *telemetry.Config
	}
	if err := local.LoadWithOptional("../../etc/orders-jobs.yaml", &c); err != nil {
		t.Fatalf("load orders-jobs.yaml: %v", err)
	}
}
