package config_test

import (
	"testing"

	"example.com/backend/examples/rpc/rates/internal/config"
	"example.com/backend/internal/platform/runtime"
)

func TestLoadsCheckedInConfig(t *testing.T) {
	var c config.Config
	if err := local.Load("../../etc/rates.yaml", &c); err != nil {
		t.Fatalf("load rates.yaml: %v", err)
	}
	if c.ListenOn != "127.0.0.1:8081" {
		t.Fatalf("unexpected rates.yaml values: %+v", c)
	}
}
