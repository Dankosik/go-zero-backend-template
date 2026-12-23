package main

import (
	"testing"

	"example.com/backend/examples/rpc/quotes/internal/config"
	"example.com/backend/internal/platform/runtime"
)

func TestExampleConfig(t *testing.T) {
	var c config.Config
	if err := local.Load("../../etc/quotes.yaml", &c); err != nil {
		t.Fatalf("load quotes.yaml: %v", err)
	}
}
