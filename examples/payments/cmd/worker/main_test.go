package main

import (
	"os"
	"path/filepath"
	"testing"

	"example.com/backend/internal/platform/runtime"
)

func TestWorkerConfigLoadsExampleYAML(t *testing.T) {
	var cfg Config
	if err := local.LoadWithOptional("worker.yaml", &cfg); err != nil {
		t.Fatalf("worker.yaml failed to load: %v", err)
	}
	if cfg.Postgres.Database != "payments" || cfg.Postgres.User != "payments_worker" ||
		cfg.Provider.ProviderName != "simpay" || cfg.Provider.MaxWorkers != 2 || cfg.Telemetry != nil {
		t.Fatalf("unexpected worker.yaml config: %+v", cfg)
	}

	raw, err := os.ReadFile("worker.yaml")
	if err != nil {
		t.Fatal(err)
	}
	withTel := filepath.Join(t.TempDir(), "worker-telemetry.yaml")
	content := string(raw) + "Telemetry:\n  Enabled: true\n  Endpoint: otel.test:4318\n  CAFile: /config/otel-ca.crt\n  SampleRatio: 0.5\n"
	if err := os.WriteFile(withTel, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	var loaded Config
	if err := local.LoadWithOptional(withTel, &loaded); err != nil {
		t.Fatalf("worker.yaml with Telemetry failed to load: %v", err)
	}
	if loaded.Telemetry == nil || !loaded.Telemetry.Enabled || loaded.Telemetry.Endpoint != "otel.test:4318" {
		t.Fatalf("unexpected telemetry config: %+v", loaded.Telemetry)
	}
}
