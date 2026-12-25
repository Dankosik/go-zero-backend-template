package httpcmd_test

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"example.com/backend/examples/payments/httpprovider"
	payrecover "example.com/backend/examples/payments/recover"
	"example.com/backend/examples/payments/recover/httpcmd"
)

func TestConfigHandlerWiring(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "api.key")
	if err := os.WriteFile(keyFile, []byte("test-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	validProvider := &httpprovider.Config{
		BaseURL:    "https://127.0.0.1:18443",
		AccountID:  "acct-1",
		APIKeyFile: keyFile,
	}

	h, err := (&httpcmd.Config{DispatchSettleWaitMillis: 250}).Handler(payrecover.Handler{})
	if err != nil {
		t.Fatalf("empty provider config failed: %v", err)
	}
	if h.DispatchSettleWait != 250*time.Millisecond || h.Provider != nil || h.Verify != nil {
		t.Fatalf("unexpected minimal handler: %+v", h)
	}

	h, err = (&httpcmd.Config{
		Provider:                 validProvider,
		OperatorProvider:         validProvider,
		DispatchSettleWaitMillis: 500,
	}).Handler(payrecover.Handler{})
	if err != nil {
		t.Fatalf("valid provider config failed: %v", err)
	}
	if h.DispatchSettleWait != 500*time.Millisecond || h.Provider == nil || h.Verify == nil {
		t.Fatalf("expected provider and verify to be wired: %+v", h)
	}

	if _, err := (&httpcmd.Config{Provider: &httpprovider.Config{}}).Handler(payrecover.Handler{}); err == nil {
		t.Fatal("expected invalid Provider config to fail")
	}
	if _, err := (&httpcmd.Config{OperatorProvider: &httpprovider.Config{}}).Handler(payrecover.Handler{}); err == nil {
		t.Fatal("expected invalid OperatorProvider config to fail")
	}
	var nilCfg *httpcmd.Config
	if _, err := nilCfg.Handler(payrecover.Handler{}); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("nil Config.Handler got %v, want ErrDenied", err)
	}
}

func TestConfigHandlerDispatchSettleWaitBoundsAndDefault(t *testing.T) {
	t.Parallel()
	const maxMillis = math.MaxInt64 / int64(time.Millisecond)

	for _, tc := range []struct {
		name   string
		millis int64
	}{
		{"negative_one", -1},
		{"min_int64", math.MinInt64},
		{"overflow_by_one", maxMillis + 1},
		{"max_int64", math.MaxInt64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := (&httpcmd.Config{DispatchSettleWaitMillis: tc.millis}).Handler(payrecover.Handler{
				DispatchSettleWait: 3 * time.Second,
			})
			if !errors.Is(err, payrecover.ErrDenied) {
				t.Fatalf("DispatchSettleWaitMillis=%d got %v, want ErrDenied", tc.millis, err)
			}
		})
	}

	t.Run("zero_preserves_caller_preset", func(t *testing.T) {
		t.Parallel()
		h, err := (&httpcmd.Config{}).Handler(payrecover.Handler{
			DispatchSettleWait: 3 * time.Second,
		})
		if err != nil {
			t.Fatalf("zero DispatchSettleWaitMillis failed: %v", err)
		}
		if h.DispatchSettleWait != 3*time.Second {
			t.Fatalf("DispatchSettleWait = %v, want 3s", h.DispatchSettleWait)
		}
	})

	t.Run("max_valid_boundary", func(t *testing.T) {
		t.Parallel()
		h, err := (&httpcmd.Config{DispatchSettleWaitMillis: maxMillis}).Handler(payrecover.Handler{
			DispatchSettleWait: 3 * time.Second,
		})
		if err != nil {
			t.Fatalf("max valid DispatchSettleWaitMillis failed: %v", err)
		}
		if want := time.Duration(maxMillis) * time.Millisecond; h.DispatchSettleWait != want {
			t.Fatalf("DispatchSettleWait = %v, want %v", h.DispatchSettleWait, want)
		}
	})
}
