package resendcmd_test

import (
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	jobs "example.com/backend/internal/platform/jobs/enqueue"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/recover/resendcmd"
	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
)

func writeCA(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.crt")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(path, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func writeSecret(t *testing.T, value string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(path, []byte(value+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestConfigHandlerVerifyClosesIdleConnectionAndPreservesErrors(t *testing.T) {
	const (
		deliveryID = "019ff8c0-7248-795e-8260-53bec31e66a1"
		sendSecret = "resendcmdSendSecret111"
		opSecret   = "resendcmdOpSecret222"
	)

	t.Run("verify_closes_idle_connection_after_lookup", func(t *testing.T) {
		closedCh := make(chan struct{}, 4)
		var getHits, postHits atomic.Int32
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				postHits.Add(1)
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			getHits.Add(1)
			if r.Header.Get("Authorization") != "Bearer "+opSecret {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"id":"email-rc-1","last_event":"delivered","created_at":"2026-12-22T00:00:00Z","tags":[{"name":"delivery_id","value":"` + deliveryID + `"}]}`))
		}))
		srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
			if state == http.StateClosed {
				select {
				case closedCh <- struct{}{}:
				default:
				}
			}
		}
		srv.StartTLS()
		t.Cleanup(srv.Close)

		ca := writeCA(t, srv)
		cfg := resendcmd.Config{
			Mail: &resend.Config{
				BaseURL:    srv.URL,
				AccountID:  "acct-main",
				APIKeyFile: writeSecret(t, sendSecret),
				CAFile:     ca,
				From:       "Invitations <no-reply@example.test>",
			},
			OperatorMail: &resend.Config{
				BaseURL:    srv.URL,
				AccountID:  "acct-main",
				APIKeyFile: writeSecret(t, opSecret),
				CAFile:     ca,
				From:       "Invitations <no-reply@example.test>",
			},
		}
		h, err := cfg.Handler(mailrecover.Handler{})
		if err != nil {
			t.Fatal(err)
		}
		if h.Transport == nil || h.Verify == nil {
			t.Fatalf("Handler missing transport or verify: %+v", h)
		}

		msg, err := h.Verify(t.Context(), deliveryID, "email-rc-1")
		if err != nil || msg.ProviderName != "resend" || msg.ProviderMessageID != "email-rc-1" ||
			msg.DeliveryIDTag != deliveryID || msg.DedupeScope != h.Transport.DedupeScope() || msg.AcceptedAt.IsZero() {
			t.Fatalf("Verify = (%+v, %v)", msg, err)
		}
		if getHits.Load() != 1 || postHits.Load() != 0 {
			t.Fatalf("Verify traffic: get=%d post=%d, want 1 and 0", getHits.Load(), postHits.Load())
		}
		select {
		case <-closedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("Verify left idle HTTPS connection open after returning")
		}
	})

	t.Run("aborted_get_verify_returns_unavailable_with_zero_posts", func(t *testing.T) {
		var getHits, postHits atomic.Int32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				getHits.Add(1)
				panic(http.ErrAbortHandler)
			}
			postHits.Add(1)
		}))
		t.Cleanup(srv.Close)

		cfg := resendcmd.Config{
			OperatorMail: &resend.Config{
				BaseURL:    srv.URL,
				AccountID:  "acct-main",
				APIKeyFile: writeSecret(t, opSecret),
				CAFile:     writeCA(t, srv),
				From:       "Invitations <no-reply@example.test>",
			},
		}
		h, err := cfg.Handler(mailrecover.Handler{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Verify(t.Context(), deliveryID, "email-rc-abort"); !errors.Is(err, mailworker.ErrUnavailable) {
			t.Fatalf("aborted Verify = %v, want mailworker.ErrUnavailable", err)
		}
		if getHits.Load() != 1 || postHits.Load() != 0 {
			t.Fatalf("aborted Verify traffic: get=%d post=%d, want 1 and 0", getHits.Load(), postHits.Load())
		}
	})

	t.Run("new_verifier_nil_returns_nil_and_client_verifies", func(t *testing.T) {
		if resendcmd.NewVerifier(nil) != nil {
			t.Fatal("NewVerifier(nil) must return nil")
		}
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer "+opSecret {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"id":"email-nv-1","last_event":"delivered","created_at":"2026-12-22T00:00:00Z","tags":[{"name":"delivery_id","value":"` + deliveryID + `"}]}`))
		}))
		t.Cleanup(srv.Close)

		opClient, err := resend.New(resend.Config{
			BaseURL:    srv.URL,
			AccountID:  "acct-main",
			APIKeyFile: writeSecret(t, opSecret),
			CAFile:     writeCA(t, srv),
			From:       "Invitations <no-reply@example.test>",
		})
		if err != nil {
			t.Fatal(err)
		}
		verify := resendcmd.NewVerifier(opClient)
		msg, err := verify(t.Context(), deliveryID, "email-nv-1")
		if err != nil || msg.ProviderName != "resend" || msg.ProviderMessageID != "email-nv-1" ||
			msg.DeliveryIDTag != deliveryID || msg.DedupeScope != opClient.DedupeScope() || msg.AcceptedAt.IsZero() {
			t.Fatalf("NewVerifier = (%+v, %v)", msg, err)
		}
	})

	t.Run("invalid_mail_or_operator_mail_rejected_without_leaking_secrets", func(t *testing.T) {
		badOpKey := writeSecret(t, opSecret+"\nsecond-line")
		cfgOp := resendcmd.Config{
			OperatorMail: &resend.Config{
				BaseURL:    "https://api.resend.com",
				AccountID:  "acct-main",
				APIKeyFile: badOpKey,
				From:       "Invitations <no-reply@example.test>",
			},
		}
		_, err := cfgOp.Handler(mailrecover.Handler{})
		if !errors.Is(err, jobs.ErrConfig) || strings.Contains(err.Error(), opSecret) {
			t.Fatalf("invalid OperatorMail = %v, want jobs.ErrConfig without secret", err)
		}

		badSendKey := writeSecret(t, sendSecret+"\nsecond-line")
		cfgMail := resendcmd.Config{
			Mail: &resend.Config{
				BaseURL:    "https://api.resend.com",
				AccountID:  "acct-main",
				APIKeyFile: badSendKey,
				From:       "Invitations <no-reply@example.test>",
			},
		}
		_, err = cfgMail.Handler(mailrecover.Handler{})
		if !errors.Is(err, jobs.ErrConfig) || strings.Contains(err.Error(), sendSecret) {
			t.Fatalf("invalid Mail = %v, want jobs.ErrConfig without secret", err)
		}
	})
}
