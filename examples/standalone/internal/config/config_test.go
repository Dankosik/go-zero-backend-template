package config_test

import (
	"testing"

	"example.com/backend/examples/standalone/internal/config"
	"example.com/backend/internal/platform/runtime"
)

func TestLoadsCheckedInConfig(t *testing.T) {
	var c config.Config
	if err := local.Load("../../etc/standalone.yaml", &c); err != nil {
		t.Fatalf("load standalone.yaml: %v", err)
	}
	if c.ListenOn != "127.0.0.1:8082" || c.MaxBytes != 4096 {
		t.Fatalf("unexpected standalone.yaml values: %+v", c)
	}
}
