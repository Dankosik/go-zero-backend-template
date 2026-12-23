package httpprovider

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"testing"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/provider"
)

func TestDispatchObservationMonotonicAndFailClosed(t *testing.T) {
	dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	dnsErr := &net.DNSError{Err: "no such host", Name: "api.example.test"}
	x509Err := x509.UnknownAuthorityError{}
	tlsVerifyErr := &tls.CertificateVerificationError{Err: errors.New("bad cert")}
	tlsRecordErr := tls.RecordHeaderError{Msg: "first record does not look like a TLS handshake"}

	t.Run("synthetic_getconn_after_write_cannot_erase_prior_attempt", func(t *testing.T) {
		obs := &dispatchObservation{}
		tr := obs.clientTrace()
		tr.GetConn("api.example.test:443")
		tr.GotConn(httptrace.GotConnInfo{Reused: true})
		tr.WroteHeaders()
		tr.GetConn("api.example.test:443")

		err := classifySendError(dialErr, obs)
		pe, ok := errors.AsType[*provider.Error](err)
		if !ok || pe.Kind != provider.OutcomeUnconfirmed || !errors.Is(err, payenqueue.ErrUnconfirmed) {
			t.Fatalf("second GetConn + dialErr after write got %v, want OutcomeUnconfirmed", err)
		}
	})

	t.Run("absence_of_httptrace_never_proves_pre_send_for_unknown_or_eof_errors", func(t *testing.T) {
		for _, errCase := range []struct {
			name string
			err  error
		}{
			{name: "eof", err: io.EOF},
			{name: "deadline", err: context.DeadlineExceeded},
			{name: "canceled", err: context.Canceled},
			{name: "read_op_error", err: &net.OpError{Op: "read", Net: "tcp", Err: errors.New("reset")}},
			{name: "tls_alert_without_handshake_failure", err: tls.AlertError(40)},
			{name: "generic", err: errors.New("transport failed")},
		} {
			t.Run(errCase.name, func(t *testing.T) {
				obs := &dispatchObservation{}
				got := classifySendError(errCase.err, obs)
				pe, ok := errors.AsType[*provider.Error](got)
				if !ok || pe.Kind != provider.OutcomeUnconfirmed || !errors.Is(got, payenqueue.ErrUnconfirmed) {
					t.Fatalf("missing trace with %s got %v, want OutcomeUnconfirmed", errCase.name, got)
				}
			})
		}
	})

	t.Run("any_post_connect_signal_or_second_getconn_blocks_pre_send_even_with_dial_error", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			setup func(*dispatchObservation)
		}{
			{
				name: "got_conn",
				setup: func(o *dispatchObservation) {
					tr := o.clientTrace()
					tr.GetConn("api.example.test:443")
					tr.GotConn(httptrace.GotConnInfo{})
				},
			},
			{
				name: "wrote_headers",
				setup: func(o *dispatchObservation) {
					tr := o.clientTrace()
					tr.GetConn("api.example.test:443")
					tr.WroteHeaders()
				},
			},
			{
				name: "wrote_request",
				setup: func(o *dispatchObservation) {
					tr := o.clientTrace()
					tr.GetConn("api.example.test:443")
					tr.WroteRequest(httptrace.WroteRequestInfo{})
				},
			},
			{
				name: "got_first_response_byte",
				setup: func(o *dispatchObservation) {
					tr := o.clientTrace()
					tr.GetConn("api.example.test:443")
					tr.GotFirstResponseByte()
				},
			},
			{
				name: "body_read",
				setup: func(o *dispatchObservation) {
					tr := o.clientTrace()
					tr.GetConn("api.example.test:443")
					tracker := &bodyReadTracker{r: bytes.NewReader([]byte(`{"k":1}`)), read: &o.bodyRead}
					var buf [1]byte
					_, _ = tracker.Read(buf[:])
				},
			},
			{
				name: "tls_succeeded",
				setup: func(o *dispatchObservation) {
					tr := o.clientTrace()
					tr.GetConn("api.example.test:443")
					tr.TLSHandshakeDone(tls.ConnectionState{}, nil)
					tr.TLSHandshakeDone(tls.ConnectionState{}, x509Err)
				},
			},
			{
				name: "multiple_get_conn_attempts",
				setup: func(o *dispatchObservation) {
					tr := o.clientTrace()
					tr.GetConn("api.example.test:443")
					tr.GetConn("api.example.test:443")
				},
			},
			{
				name:  "zero_get_conn_attempts",
				setup: func(*dispatchObservation) {},
			},
			{
				name:  "nil_observation",
				setup: nil,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var obs *dispatchObservation
				if tc.setup != nil {
					obs = &dispatchObservation{}
					tc.setup(obs)
				}
				got := classifySendError(dialErr, obs)
				pe, ok := errors.AsType[*provider.Error](got)
				if !ok || pe.Kind != provider.OutcomeUnconfirmed || !errors.Is(got, payenqueue.ErrUnconfirmed) {
					t.Fatalf("%s got %v, want OutcomeUnconfirmed", tc.name, got)
				}
			})
		}
	})

	t.Run("confirmed_first_attempt_dial_or_tls_handshake_failure_is_pre_send", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			err       error
			tlsFailed bool
		}{
			{name: "dial", err: dialErr},
			{name: "dns", err: dnsErr},
			{name: "x509_unknown_authority", err: x509Err},
			{name: "tls_cert_verification", err: tlsVerifyErr},
			{name: "tls_record_header", err: tlsRecordErr},
			{name: "tls_handshake_done_failed_eof", err: io.EOF, tlsFailed: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				obs := &dispatchObservation{}
				tr := obs.clientTrace()
				tr.GetConn("api.example.test:443")
				if tc.tlsFailed {
					tr.TLSHandshakeDone(tls.ConnectionState{}, tc.err)
				}
				got := classifySendError(tc.err, obs)
				pe, ok := errors.AsType[*provider.Error](got)
				if !ok || pe.Kind != provider.OutcomeUnavailablePreSend || !errors.Is(got, payenqueue.ErrProviderUnavailable) {
					t.Fatalf("%s got %v, want OutcomeUnavailablePreSend", tc.name, got)
				}
			})
		}
	})

	t.Run("empty_body_post_is_rejected_before_transport", func(t *testing.T) {
		c := &Client{baseURL: "https://api.example.test", http: &http.Client{}}
		_, err := c.sendCharge(t.Context(), "pay-1", "att-1", nil)
		pe, ok := errors.AsType[*provider.Error](err)
		if !ok || pe.Kind != provider.OutcomeRejectedPermanent || !errors.Is(err, payenqueue.ErrRejected) {
			t.Fatalf("empty body sendCharge got %v, want OutcomeRejectedPermanent", err)
		}
	})

	t.Run("transport_disables_env_proxy_and_enforces_tls12_http2", func(t *testing.T) {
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
	})
}
