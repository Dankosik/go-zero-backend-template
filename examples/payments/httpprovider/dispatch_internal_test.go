package httpprovider

import (
	"crypto/tls"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/provider"
)

func TestSendChargeRejectsEmptyBeforeTransport(t *testing.T) {
	c := &Client{baseURL: "https://api.example.test", http: &http.Client{}}
	_, err := c.sendCharge(t.Context(), "pay-1", "att-1", nil)
	pe, ok := errors.AsType[*provider.Error](err)
	if !ok || pe.Kind != provider.OutcomeRejectedPermanent || !errors.Is(err, payenqueue.ErrRejected) {
		t.Fatalf("empty body sendCharge got %v, want OutcomeRejectedPermanent", err)
	}
}

func TestPaymentTransportDisablesProxy(t *testing.T) {
	keyPath := filepath.Join(t.TempDir(), "api.key")
	if err := os.WriteFile(keyPath, []byte("transport-check-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cl, err := New(Config{
		BaseURL:    "https://api.example.test",
		AccountID:  "merchant-01",
		APIKeyFile: keyPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.CloseIdleConnections)
	tr, ok := cl.http.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport type = %T, want *http.Transport", cl.http.Transport)
	}
	if tr.Proxy != nil {
		t.Fatal("transport Proxy must be nil to ignore environment proxies")
	}
	if tr.TLSClientConfig == nil || tr.TLSClientConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("TLS MinVersion = %+v, want TLS 1.2", tr.TLSClientConfig)
	}
	if !tr.ForceAttemptHTTP2 {
		t.Fatal("ForceAttemptHTTP2 = false, want true")
	}
}
