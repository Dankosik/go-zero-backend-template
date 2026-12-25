package config_test

import (
	"testing"

	"example.com/backend/examples/rpc/quotes/internal/config"
	"example.com/backend/internal/platform/runtime"
)

func TestLoadsCheckedInConfig(t *testing.T) {
	var c config.Config
	if err := local.Load("../../etc/quotes.yaml", &c); err != nil {
		t.Fatalf("load quotes.yaml: %v", err)
	}
	if c.ListenOn != "127.0.0.1:8080" || c.Peers.Rates.Target != "127.0.0.1:8081" {
		t.Fatalf("unexpected quotes.yaml values: %+v", c)
	}
}
