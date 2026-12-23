//go:build integration

package main

import (
	"testing"

	"example.com/backend/internal/platform/runtime"
)

func TestExampleConfig(t *testing.T) {
	var c config
	if err := local.Load("../../../etc/orders.yaml", &c); err != nil {
		t.Fatalf("load orders.yaml: %v", err)
	}
}
