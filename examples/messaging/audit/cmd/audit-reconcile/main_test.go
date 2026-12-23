package main

import (
	"testing"

	"example.com/backend/internal/platform/recovery"
)

func TestExampleConfig(t *testing.T) {
	var cfg config
	if err := recovery.Load("../../etc/audit-reconcile.yaml", &cfg); err != nil {
		t.Fatalf("load audit-reconcile.yaml: %v", err)
	}
	if cfg.LogicalConsumer == "" || cfg.Durable == "" || cfg.Generation == "" {
		t.Fatalf("incomplete audit-reconcile config: %+v", cfg)
	}
}
