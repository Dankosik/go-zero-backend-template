package svc_test

import (
	"errors"
	"testing"

	"example.com/backend/examples/messaging/orders/internal/svc"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

func TestNewValidatesRemoteBeforePostgres(t *testing.T) {
	cfg := local.Config{
		ListenOn:      "127.0.0.1:8080",
		Profile:       "local",
		MaxConcurrent: 8,
		MaxBytes:      4096,
		TimeoutMillis: 1800,
	}
	remote := local.Peer{Target: cfg.ListenOn, TimeoutMillis: 400}
	want := remote.Validate(cfg)
	if want == nil {
		t.Fatal("expected invalid peer configuration")
	}

	got, err := svc.New(t.Context(), cfg, remote, postgres.Config{})
	if got != nil {
		_ = got.Close()
		t.Fatal("expected nil ServiceContext on invalid remote")
	}
	if err == nil || errors.Is(err, postgres.ErrConfig) || err.Error() != want.Error() {
		t.Fatalf("svc.New = %v, want remote validation error %q before postgres validation", err, want.Error())
	}
}
