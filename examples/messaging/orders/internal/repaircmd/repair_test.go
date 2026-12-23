package repaircmd

import (
	"testing"

	"example.com/backend/internal/platform/recovery"
)

func TestExampleConfig(t *testing.T) {
	var cfg Config
	if err := recovery.Load("../../etc/orders-repair.yaml", &cfg); err != nil {
		t.Fatalf("load orders-repair.yaml: %v", err)
	}
	if cfg.Operator == "" || cfg.ApprovalFile == "" {
		t.Fatalf("incomplete orders-repair config: %+v", cfg)
	}
}
