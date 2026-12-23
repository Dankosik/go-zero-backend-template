package main

import (
	"testing"

	"example.com/backend/internal/platform/runtime"
)

func TestExampleConfig(t *testing.T) {
	var c local.Config
	if err := local.Load("../../etc/catalog.yaml", &c); err != nil {
		t.Fatalf("load catalog.yaml: %v", err)
	}
}
