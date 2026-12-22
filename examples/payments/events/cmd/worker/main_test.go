package main

import (
	"testing"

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
