package main

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"example.com/backend/examples/payments/httpprovider"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/runtime"
)

func TestLoadsCheckedInConfig(t *testing.T) {
	t.Parallel()
	var c Config
	if err := local.Load("worker.yaml", &c); err != nil {
		t.Fatalf("load worker.yaml: %v", err)
	}
	if c.Postgres.Database != "payments" || c.Provider.ProviderName != "simpay" || c.Provider.MaxWorkers != 2 {
		t.Fatalf("unexpected worker.yaml values: %+v", c)
	}
}

func validProviderConfig(t *testing.T) httpprovider.Config {
	t.Helper()
	keyPath := filepath.Join(t.TempDir(), "api.key")
	if err := os.WriteFile(keyPath, []byte("test-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return httpprovider.Config{
		BaseURL:    "https://127.0.0.1:18443",
		AccountID:  "merchant-01",
		APIKeyFile: keyPath,
	}
}

func TestRunWithConfigValidatesDispatchSettings(t *testing.T) {
	t.Parallel()
	const maxMillis = math.MaxInt64 / int64(time.Millisecond)
	prov := validProviderConfig(t)

	invalid := []struct {
		name        string
		settleWait  int64
		maxAttempts int64
	}{
		{"negative_settle_wait", -1, 0},
		{"min_int64_settle_wait", math.MinInt64, 0},
		{"overflow_settle_wait_by_one", maxMillis + 1, 0},
		{"max_int64_settle_wait", math.MaxInt64, 0},
		{"negative_max_dispatch_attempts", 0, -1},
		{"min_int64_max_dispatch_attempts", 0, math.MinInt64},
	}
	for _, tc := range invalid {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			t.Parallel()
			err := runWithConfig(t.Context(), nil, Config{
				Provider:                 prov,
				DispatchSettleWaitMillis: tc.settleWait,
				MaxDispatchAttempts:      tc.maxAttempts,
			})
			if !errors.Is(err, jobs.ErrConfig) {
				t.Fatalf("got %v, want jobs.ErrConfig", err)
			}
		})
	}

	valid := []struct {
		name        string
		settleWait  int64
		maxAttempts int64
	}{
		{"zero_defaults", 0, 0},
		{"max_valid_settle_wait_boundary", maxMillis, 3},
	}
	for _, tc := range valid {
		t.Run("accept_"+tc.name, func(t *testing.T) {
			t.Parallel()
			err := runWithConfig(t.Context(), nil, Config{
				Provider:                 prov,
				DispatchSettleWaitMillis: tc.settleWait,
				MaxDispatchAttempts:      tc.maxAttempts,
			})
			if !errors.Is(err, jobs.ErrAccess) {
				t.Fatalf("got %v, want jobs.ErrAccess after config validation passes", err)
			}
		})
	}
}
