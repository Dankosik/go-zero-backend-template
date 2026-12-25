//go:build integration

package main

import (
	"testing"

	"example.com/backend/internal/platform/runtime"
)

func TestLoadsCheckedInConfig(t *testing.T) {
	var c config
	if err := local.Load("../../../etc/orders.yaml", &c); err != nil {
		t.Fatalf("load orders.yaml: %v", err)
	}
	if c.ListenOn != "127.0.0.1:8080" || c.Peers.Catalog.Target != "127.0.0.1:8090" || c.Postgres.Database != "orders" {
		t.Fatalf("unexpected orders.yaml values: %+v", c)
	}
}
