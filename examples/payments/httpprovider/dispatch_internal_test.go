package httpprovider

import (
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

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func newSyntheticClient(rt http.RoundTripper) *Client {
	return &Client{
		providerName: defaultProviderName,
		baseURL:      "https://api.example.test",
		dedupeScope:  "simpay|https://api.example.test|merchant-01",
		apiKey:       "synthetic-key",
		http:         &http.Client{Transport: rt},
	}
}

func TestDispatchObservationMonotonicAndFailClosed(t *testing.T) {
	payload := []byte(`{"merchant_ref":"pay-1"}`)
	dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	dnsErr := &net.DNSError{Err: "no such host", Name: "api.example.test"}
	x509Err := x509.UnknownAuthorityError{}
	tlsVerifyErr := &tls.CertificateVerificationError{Err: errors.New("bad cert")}
	tlsRecordErr := tls.RecordHeaderError{Msg: "first record does not look like a TLS handshake"}

	t.Run("synthetic_getconn_after_write_cannot_erase_prior_attempt", func(t *testing.T) {
		cl := newSyntheticClient(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if tr := httptrace.ContextClientTrace(r.Context()); tr != nil {
				if tr.GetConn != nil {
					tr.GetConn("api.example.test:443")
				}
				if tr.GotConn != nil {
					tr.GotConn(httptrace.GotConnInfo{Reused: true})
				}
				if tr.WroteHeaders != nil {
					tr.WroteHeaders()
				}
				if tr.GetConn != nil {
					tr.GetConn("api.example.test:443")
				}
			}
			return nil, dialErr
		}))
		_, err := cl.sendCharge(t.Context(), "pay-1", "att-1", payload)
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
				cl := newSyntheticClient(roundTripFunc(func(*http.Request) (*http.Response, error) {
					return nil, errCase.err
				}))
				_, got := cl.sendCharge(t.Context(), "pay-1", "att-1", payload)
				pe, ok := errors.AsType[*provider.Error](got)
				if !ok || pe.Kind != provider.OutcomeUnconfirmed || !errors.Is(got, payenqueue.ErrUnconfirmed) {
					t.Fatalf("missing trace with %s got %v, want OutcomeUnconfirmed", errCase.name, got)
				}
			})
		}
	})

	t.Run("any_post_connect_signal_or_second_getconn_blocks_pre_send_even_with_dial_error", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			rt   roundTripFunc
		}{
			{
				name: "got_conn",
				rt: func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil {
						if tr.GetConn != nil {
							tr.GetConn("api.example.test:443")
						}
						if tr.GotConn != nil {
							tr.GotConn(httptrace.GotConnInfo{})
						}
					}
					return nil, dialErr
				},
			},
			{
				name: "wrote_header_field",
				rt: func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil {
						if tr.GetConn != nil {
							tr.GetConn("api.example.test:443")
						}
						if tr.WroteHeaderField != nil {
							tr.WroteHeaderField("Authorization", []string{"Bearer x"})
						}
					}
					return nil, dialErr
				},
			},
			{
				name: "wrote_headers",
				rt: func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil {
						if tr.GetConn != nil {
							tr.GetConn("api.example.test:443")
						}
						if tr.WroteHeaders != nil {
							tr.WroteHeaders()
						}
					}
					return nil, dialErr
				},
			},
			{
				name: "wrote_request",
				rt: func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil {
						if tr.GetConn != nil {
							tr.GetConn("api.example.test:443")
						}
						if tr.WroteRequest != nil {
							tr.WroteRequest(httptrace.WroteRequestInfo{})
						}
					}
					return nil, dialErr
				},
			},
			{
				name: "got_first_response_byte",
				rt: func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil {
						if tr.GetConn != nil {
							tr.GetConn("api.example.test:443")
						}
						if tr.GotFirstResponseByte != nil {
							tr.GotFirstResponseByte()
						}
					}
					return nil, dialErr
				},
			},
			{
				name: "body_read",
				rt: func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil && tr.GetConn != nil {
						tr.GetConn("api.example.test:443")
					}
					var buf [1]byte
					_, _ = r.Body.Read(buf[:])
					return nil, dialErr
				},
			},
			{
				name: "tls_succeeded",
				rt: func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil {
						if tr.GetConn != nil {
							tr.GetConn("api.example.test:443")
						}
						if tr.TLSHandshakeDone != nil {
							tr.TLSHandshakeDone(tls.ConnectionState{}, nil)
							tr.TLSHandshakeDone(tls.ConnectionState{}, x509Err)
						}
					}
					return nil, dialErr
				},
			},
			{
				name: "multiple_get_conn_attempts",
				rt: func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil && tr.GetConn != nil {
						tr.GetConn("api.example.test:443")
						tr.GetConn("api.example.test:443")
					}
					return nil, dialErr
				},
			},
			{
				name: "zero_get_conn_attempts",
				rt: func(*http.Request) (*http.Response, error) {
					return nil, dialErr
				},
			},
			{
				name: "tls_handshake_canceled_stays_unconfirmed",
				rt: func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil {
						if tr.GetConn != nil {
							tr.GetConn("api.example.test:443")
						}
						if tr.TLSHandshakeDone != nil {
							tr.TLSHandshakeDone(tls.ConnectionState{}, context.Canceled)
						}
					}
					return nil, context.Canceled
				},
			},
			{
				name: "tls_handshake_deadline_stays_unconfirmed",
				rt: func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil {
						if tr.GetConn != nil {
							tr.GetConn("api.example.test:443")
						}
						if tr.TLSHandshakeDone != nil {
							tr.TLSHandshakeDone(tls.ConnectionState{}, context.DeadlineExceeded)
						}
					}
					return nil, context.DeadlineExceeded
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cl := newSyntheticClient(tc.rt)
				_, got := cl.sendCharge(t.Context(), "pay-1", "att-1", payload)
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
			{name: "scheme_mismatch", err: http.ErrSchemeMismatch},
			{name: "tls_handshake_done_failed_eof", err: io.EOF, tlsFailed: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cl := newSyntheticClient(roundTripFunc(func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil {
						if tr.GetConn != nil {
							tr.GetConn("api.example.test:443")
						}
						if tc.tlsFailed && tr.TLSHandshakeDone != nil {
							tr.TLSHandshakeDone(tls.ConnectionState{}, tc.err)
						}
					}
					return nil, tc.err
				}))
				_, got := cl.sendCharge(t.Context(), "pay-1", "att-1", payload)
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
