package main

import (
	"testing"

	"example.com/backend/examples/rpc/rates/internal/config"
	"example.com/backend/internal/platform/runtime"
)

func TestExampleConfig(t *testing.T) {
	var c config.Config
	if err := local.Load("../../etc/rates.yaml", &c); err != nil {
		t.Fatalf("load rates.yaml: %v", err)
	}
}
