package resend

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	mailworker "example.com/backend/internal/platform/mail/worker"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestResendTransportDisablesProxy(t *testing.T) {
	key := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(key, []byte("synthetic-key"), 0o600); err != nil {
		t.Fatal(err)
	}
	client, err := New(Config{
		BaseURL:              "https://provider.test",
		AccountID:            "acct-main",
		APIKeyFile:           key,
		From:                 "Invitations <no-reply@example.test>",
		RequestTimeoutMillis: 150,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	tr, ok := client.http.Transport.(*http.Transport)
	if !ok || tr.Proxy != nil {
		t.Fatal("expected a direct HTTP transport with Proxy disabled")
	}
	if tr.TLSHandshakeTimeout != 150*time.Millisecond || tr.ResponseHeaderTimeout != 150*time.Millisecond {
		t.Fatalf("timeouts not clamped to caller budget: tls=%v header=%v", tr.TLSHandshakeTimeout, tr.ResponseHeaderTimeout)
	}
}

func TestSendBodyRejectsEmptyBeforeTransport(t *testing.T) {
	var calls atomic.Int32
	tr := roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, errors.New("must not reach transport")
	})
	cl := &Client{baseURL: "https://provider.test", http: &http.Client{Transport: tr}}
	for _, empty := range [][]byte{nil, {}} {
		_, err := cl.sendBody(t.Context(), "k-empty", empty)
		se, ok := errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeRejectedPermanent || !errors.Is(err, mailworker.ErrRejected) {
			t.Fatalf("empty body = %v, want OutcomeRejectedPermanent", err)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("empty body reached transport %d times, want 0", calls.Load())
	}
}
