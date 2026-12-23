package resend

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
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

func newSyntheticClient(rt http.RoundTripper) *Client {
	return &Client{
		baseURL:     "https://provider.test",
		dedupeScope: "resend|https://provider.test|acct-main",
		apiKey:      "synthetic-key",
		from:        "Invitations <no-reply@example.test>",
		http:        &http.Client{Transport: rt},
	}
}

func TestSendBodySyntheticMultiAttemptAndSilentTrace(t *testing.T) {
	payload := []byte(`{"from":"no-reply@example.test","to":["guest@example.test"]}`)

	t.Run("getconn_reset_after_prior_write_followed_by_dial_error_stays_unconfirmed", func(t *testing.T) {
		cl := newSyntheticClient(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			tr := httptrace.ContextClientTrace(r.Context())
			if tr != nil {
				if tr.GetConn != nil {
					tr.GetConn("provider.test:443")
				}
				if tr.GotConn != nil {
					tr.GotConn(httptrace.GotConnInfo{Reused: true})
				}
				if tr.WroteHeaders != nil {
					tr.WroteHeaders()
				}
				if tr.GetConn != nil {
					tr.GetConn("provider.test:443")
				}
			}
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
		}))
		_, err := cl.sendBody(t.Context(), "k-1", payload)
		se, ok := errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnconfirmed || !errors.Is(err, mailworker.ErrUnconfirmed) {
			t.Fatalf("second GetConn + dial after write = %v, want OutcomeUnconfirmed", err)
		}
	})

	t.Run("dial_error_after_prior_write_without_second_getconn_stays_unconfirmed", func(t *testing.T) {
		cl := newSyntheticClient(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			tr := httptrace.ContextClientTrace(r.Context())
			if tr != nil {
				if tr.GotConn != nil {
					tr.GotConn(httptrace.GotConnInfo{})
				}
				if tr.WroteHeaders != nil {
					tr.WroteHeaders()
				}
			}
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
		}))
		_, err := cl.sendBody(t.Context(), "k-2", payload)
		se, ok := errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnconfirmed || !errors.Is(err, mailworker.ErrUnconfirmed) {
			t.Fatalf("dial error after write = %v, want OutcomeUnconfirmed", err)
		}
	})

	t.Run("gotconn_only_before_dial_error_stays_unconfirmed", func(t *testing.T) {
		cl := newSyntheticClient(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if tr := httptrace.ContextClientTrace(r.Context()); tr != nil && tr.GotConn != nil {
				tr.GotConn(httptrace.GotConnInfo{Reused: true})
			}
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
		}))
		_, err := cl.sendBody(t.Context(), "k-gotconn-only", payload)
		se, ok := errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnconfirmed || !errors.Is(err, mailworker.ErrUnconfirmed) {
			t.Fatalf("GotConn-only then dial error = %v, want OutcomeUnconfirmed", err)
		}
	})

	t.Run("silent_trace_non_presend_errors_stay_unconfirmed", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
		}{
			{name: "eof_without_trace", err: io.EOF},
			{name: "canceled_after_entry_without_trace", err: context.Canceled},
			{name: "read_op_error_without_trace", err: &net.OpError{Op: "read", Net: "tcp", Err: errors.New("reset")}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cl := newSyntheticClient(roundTripFunc(func(*http.Request) (*http.Response, error) {
					return nil, tc.err
				}))
				_, err := cl.sendBody(t.Context(), "k-silent", payload)
				se, ok := errors.AsType[*mailworker.SendError](err)
				if !ok || se.Kind != mailworker.OutcomeUnconfirmed || !errors.Is(err, mailworker.ErrUnconfirmed) {
					t.Fatalf("%s = %v, want OutcomeUnconfirmed", tc.name, err)
				}
			})
		}
	})

	t.Run("body_read_without_trace_then_dial_error_stays_unconfirmed", func(t *testing.T) {
		cl := newSyntheticClient(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			var buf [1]byte
			_, _ = r.Body.Read(buf[:])
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
		}))
		_, err := cl.sendBody(t.Context(), "k-body-read", payload)
		se, ok := errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnconfirmed || !errors.Is(err, mailworker.ErrUnconfirmed) {
			t.Fatalf("body read then dial error = %v, want OutcomeUnconfirmed", err)
		}
	})

	t.Run("empty_body_rejected_before_transport", func(t *testing.T) {
		var calls atomic.Int32
		cl := newSyntheticClient(roundTripFunc(func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			return nil, errors.New("must not reach transport")
		}))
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
	})

	t.Run("silent_trace_dial_and_tls_alert_and_multi_getconn_and_tls_succeeded_stay_unconfirmed", func(t *testing.T) {
		dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
		for _, tc := range []struct {
			name string
			rt   roundTripFunc
		}{
			{
				name: "zero_get_conn_dial",
				rt: func(*http.Request) (*http.Response, error) {
					return nil, dialErr
				},
			},
			{
				name: "multiple_get_conn_dial",
				rt: func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil && tr.GetConn != nil {
						tr.GetConn("provider.test:443")
						tr.GetConn("provider.test:443")
					}
					return nil, dialErr
				},
			},
			{
				name: "tls_succeeded_then_dial",
				rt: func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil {
						if tr.GetConn != nil {
							tr.GetConn("provider.test:443")
						}
						if tr.TLSHandshakeDone != nil {
							tr.TLSHandshakeDone(tls.ConnectionState{}, nil)
						}
					}
					return nil, dialErr
				},
			},
			{
				name: "got_first_response_byte_then_dial",
				rt: func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil {
						if tr.GetConn != nil {
							tr.GetConn("provider.test:443")
						}
						if tr.GotFirstResponseByte != nil {
							tr.GotFirstResponseByte()
						}
					}
					return nil, dialErr
				},
			},
			{
				name: "tls_alert_without_handshake_failure",
				rt: func(r *http.Request) (*http.Response, error) {
					if tr := httptrace.ContextClientTrace(r.Context()); tr != nil && tr.GetConn != nil {
						tr.GetConn("provider.test:443")
					}
					return nil, tls.AlertError(40)
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cl := newSyntheticClient(tc.rt)
				_, err := cl.sendBody(t.Context(), "k-failclosed", payload)
				se, ok := errors.AsType[*mailworker.SendError](err)
				if !ok || se.Kind != mailworker.OutcomeUnconfirmed || !errors.Is(err, mailworker.ErrUnconfirmed) {
					t.Fatalf("%s = %v, want OutcomeUnconfirmed", tc.name, err)
				}
			})
		}
	})

	t.Run("fresh_dial_error_with_single_getconn_stays_unavailable", func(t *testing.T) {
		cl := newSyntheticClient(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if tr := httptrace.ContextClientTrace(r.Context()); tr != nil && tr.GetConn != nil {
				tr.GetConn("provider.test:443")
			}
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
		}))
		_, err := cl.sendBody(t.Context(), "k-dial-ok", payload)
		se, ok := errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnavailable || !errors.Is(err, mailworker.ErrUnavailable) {
			t.Fatalf("fresh dial error = %v, want OutcomeUnavailable", err)
		}
	})
}
