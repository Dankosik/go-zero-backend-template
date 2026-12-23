package main

import (
	"testing"

	"example.com/backend/internal/platform/runtime"
)

func TestExampleConfig(t *testing.T) {
	var c config
	if err := local.Load("../../etc/audit.yaml", &c); err != nil {
		t.Fatalf("load audit.yaml: %v", err)
	}
	if c.LogicalConsumer == "" || c.Durable == "" || c.Generation == "" {
		t.Fatalf("incomplete audit config: %+v", c)
	}
}
