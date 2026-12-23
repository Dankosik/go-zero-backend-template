package providerhttp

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
	"sync/atomic"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestNewClientTransportDefaultsAndClamping(t *testing.T) {
	t.Parallel()
	short, err := NewClient(ClientConfig{Timeout: 150 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer short.CloseIdleConnections()
	tr, ok := short.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport type = %T, want *http.Transport", short.Transport)
	}
	if tr.Proxy != nil {
		t.Fatal("Proxy must be nil")
	}
	if tr.TLSClientConfig == nil || tr.TLSClientConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("TLSClientConfig = %+v, want MinVersion TLS 1.2", tr.TLSClientConfig)
	}
	if !tr.ForceAttemptHTTP2 {
		t.Fatal("ForceAttemptHTTP2 = false, want true")
	}
	if tr.TLSHandshakeTimeout != 150*time.Millisecond || tr.ResponseHeaderTimeout != 150*time.Millisecond {
		t.Fatalf("timeouts not clamped to caller budget: tls=%v header=%v", tr.TLSHandshakeTimeout, tr.ResponseHeaderTimeout)
	}
	if tr.MaxIdleConns != defaultMaxIdleConns || tr.MaxIdleConnsPerHost != defaultMaxIdleConns || tr.IdleConnTimeout != defaultIdleConnTimeout {
		t.Fatalf("unexpected pool defaults: max=%d perHost=%d idle=%v", tr.MaxIdleConns, tr.MaxIdleConnsPerHost, tr.IdleConnTimeout)
	}

	custom, err := NewClient(ClientConfig{
		Timeout:               3 * time.Second,
		DialTimeout:           400 * time.Millisecond,
		TLSHandshakeTimeout:   600 * time.Millisecond,
		ResponseHeaderTimeout: 2 * time.Second,
		MaxIdleConns:          8,
		MaxIdleConnsPerHost:   4,
		IdleConnTimeout:       10 * time.Second,
		KeepAlive:             15 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer custom.CloseIdleConnections()
	ctr, ok := custom.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("custom transport type = %T, want *http.Transport", custom.Transport)
	}
	if ctr.TLSHandshakeTimeout != 600*time.Millisecond || ctr.ResponseHeaderTimeout != 2*time.Second ||
		ctr.MaxIdleConns != 8 || ctr.MaxIdleConnsPerHost != 4 || ctr.IdleConnTimeout != 10*time.Second {
		t.Fatalf("custom overrides not applied: %+v", ctr)
	}

	resolvedShort, err := resolveClientConfig(ClientConfig{Timeout: 150 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if resolvedShort.dialTimeout != 150*time.Millisecond || resolvedShort.keepAlive != defaultKeepAlive {
		t.Fatalf("short resolved dial/keepAlive = (%v, %v), want (150ms, %v)", resolvedShort.dialTimeout, resolvedShort.keepAlive, defaultKeepAlive)
	}

	resolvedCustom, err := resolveClientConfig(ClientConfig{
		Timeout:     3 * time.Second,
		DialTimeout: 400 * time.Millisecond,
		KeepAlive:   15 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if resolvedCustom.dialTimeout != 400*time.Millisecond || resolvedCustom.keepAlive != 15*time.Second {
		t.Fatalf("custom resolved dial/keepAlive = (%v, %v), want (400ms, 15s)", resolvedCustom.dialTimeout, resolvedCustom.keepAlive)
	}

	perHostOnly, err := resolveClientConfig(ClientConfig{Timeout: time.Second, MaxIdleConnsPerHost: 4})
	if err != nil {
		t.Fatal(err)
	}
	if perHostOnly.maxIdleConns != 4 || perHostOnly.maxIdleConnsPerHost != 4 {
		t.Fatalf("perHostOnly pool = (%d, %d), want (4, 4)", perHostOnly.maxIdleConns, perHostOnly.maxIdleConnsPerHost)
	}

	maxIdleOnly, err := resolveClientConfig(ClientConfig{Timeout: time.Second, MaxIdleConns: 12})
	if err != nil {
		t.Fatal(err)
	}
	if maxIdleOnly.maxIdleConns != 12 || maxIdleOnly.maxIdleConnsPerHost != 12 {
		t.Fatalf("maxIdleOnly pool = (%d, %d), want (12, 12)", maxIdleOnly.maxIdleConns, maxIdleOnly.maxIdleConnsPerHost)
	}
}

func TestDispatchObservationMonotonicAndFailClosed(t *testing.T) {
	t.Parallel()
	dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	dnsErr := &net.DNSError{Err: "no such host", Name: "api.example.test"}
	x509Err := x509.UnknownAuthorityError{}
	tlsVerifyErr := &tls.CertificateVerificationError{Err: errors.New("bad cert")}
	tlsRecordErr := tls.RecordHeaderError{Msg: "first record does not look like a TLS handshake"}
	tlsAlertErr := tls.AlertError(70)
	tlsTimeoutErr := errors.New("synthetic tls handshake timeout")

	t.Run("absence_of_httptrace_never_proves_pre_send", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name string
			err  error
		}{
			{name: "dial", err: dialErr},
			{name: "dns", err: dnsErr},
			{name: "x509", err: x509Err},
			{name: "eof", err: io.EOF},
			{name: "deadline", err: context.DeadlineExceeded},
			{name: "canceled", err: context.Canceled},
			{name: "read_op_error", err: &net.OpError{Op: "read", Net: "tcp", Err: errors.New("reset")}},
			{name: "tls_alert_without_handshake_failure", err: tlsAlertErr},
			{name: "generic", err: errors.New("transport failed")},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				obs := &dispatchObservation{}
				if obs.preSendProven(tc.err) {
					t.Fatalf("silent trace with %s returned preSendProven=true", tc.name)
				}
			})
		}
	})

	t.Run("any_post_connect_signal_or_multi_getconn_blocks_pre_send", func(t *testing.T) {
		t.Parallel()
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
				name: "wrote_header_field",
				setup: func(o *dispatchObservation) {
					tr := o.clientTrace()
					tr.GetConn("api.example.test:443")
					tr.WroteHeaderField("Authorization", []string{"Bearer x"})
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
					tracker := &bodyReadTracker{r: bytes.NewReader([]byte(`{"k":1}`)), read: &o.postConnect}
					var buf [1]byte
					_, _ = tracker.Read(buf[:])
				},
			},
			{
				name: "tls_succeeded_then_failed",
				setup: func(o *dispatchObservation) {
					tr := o.clientTrace()
					tr.GetConn("api.example.test:443")
					tr.TLSHandshakeDone(tls.ConnectionState{}, nil)
					tr.TLSHandshakeDone(tls.ConnectionState{}, x509Err)
				},
			},
			{
				name: "second_getconn_after_write",
				setup: func(o *dispatchObservation) {
					tr := o.clientTrace()
					tr.GetConn("api.example.test:443")
					tr.GotConn(httptrace.GotConnInfo{Reused: true})
					tr.WroteHeaders()
					tr.GetConn("api.example.test:443")
				},
			},
			{
				name: "multiple_getconn_without_gotconn",
				setup: func(o *dispatchObservation) {
					tr := o.clientTrace()
					tr.GetConn("api.example.test:443")
					tr.GetConn("api.example.test:443")
				},
			},
			{
				name:  "nil_observation",
				setup: nil,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				var obs *dispatchObservation
				if tc.setup != nil {
					obs = &dispatchObservation{}
					tc.setup(obs)
				}
				if obs.preSendProven(dialErr) {
					t.Fatalf("%s returned preSendProven=true", tc.name)
				}
			})
		}
	})

	t.Run("tls_handshake_cancel_deadline_and_mismatch_fail_closed", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name     string
			tlsErr   error
			returned error
		}{
			{name: "canceled", tlsErr: context.Canceled, returned: context.Canceled},
			{name: "deadline", tlsErr: context.DeadlineExceeded, returned: context.DeadlineExceeded},
			{name: "mismatched_error", tlsErr: io.EOF, returned: errors.New("other error")},
			{name: "tls_alert_without_handshake_hook", tlsErr: nil, returned: tlsAlertErr},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				obs := &dispatchObservation{}
				tr := obs.clientTrace()
				tr.GetConn("api.example.test:443")
				if tc.tlsErr != nil {
					tr.TLSHandshakeDone(tls.ConnectionState{}, tc.tlsErr)
				}
				if obs.preSendProven(tc.returned) {
					t.Fatalf("%s returned preSendProven=true", tc.name)
				}
			})
		}
	})

	t.Run("confirmed_first_attempt_dial_or_tls_failure_is_pre_send", func(t *testing.T) {
		t.Parallel()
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
			{name: "tls_handshake_eof", err: io.EOF, tlsFailed: true},
			{name: "tls_handshake_alert", err: tlsAlertErr, tlsFailed: true},
			{name: "tls_handshake_timeout", err: tlsTimeoutErr, tlsFailed: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				obs := &dispatchObservation{}
				tr := obs.clientTrace()
				tr.GetConn("api.example.test:443")
				if tc.tlsFailed {
					tr.TLSHandshakeDone(tls.ConnectionState{}, tc.err)
				}
				if !obs.preSendProven(tc.err) {
					t.Fatalf("%s returned preSendProven=false, want true", tc.name)
				}
			})
		}
	})

	t.Run("do_non_empty_synthetic_roundtripper_enforces_getconn_and_body_read", func(t *testing.T) {
		t.Parallel()
		payload := []byte(`{"ok":true}`)
		makeReq := func(t *testing.T) *http.Request {
			t.Helper()
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://provider.test/v1", http.NoBody)
			if err != nil {
				t.Fatal(err)
			}
			return req
		}

		silentClient := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, dialErr
		})}
		if _, err := DoNonEmpty(silentClient, makeReq(t), payload, 64); !errors.Is(err, ErrUnconfirmed) {
			t.Fatalf("silent trace dial error = %v, want ErrUnconfirmed", err)
		}

		bodyReadClient := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if tr := httptrace.ContextClientTrace(r.Context()); tr != nil && tr.GetConn != nil {
				tr.GetConn("provider.test:443")
			}
			var buf [1]byte
			_, _ = r.Body.Read(buf[:])
			return nil, dialErr
		})}
		if _, err := DoNonEmpty(bodyReadClient, makeReq(t), payload, 64); !errors.Is(err, ErrUnconfirmed) {
			t.Fatalf("body read then dial error = %v, want ErrUnconfirmed", err)
		}

		var gotContentLength int64
		var hadGetBody atomic.Bool
		dialClient := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			gotContentLength = r.ContentLength
			hadGetBody.Store(r.GetBody != nil)
			if tr := httptrace.ContextClientTrace(r.Context()); tr != nil && tr.GetConn != nil {
				tr.GetConn("provider.test:443")
			}
			return nil, dialErr
		})}
		if _, err := DoNonEmpty(dialClient, makeReq(t), payload, 64); !errors.Is(err, ErrPreSend) {
			t.Fatalf("single GetConn dial error = %v, want ErrPreSend", err)
		}
		if gotContentLength != int64(len(payload)) || hadGetBody.Load() {
			t.Fatalf("request metadata: contentLength=%d hadGetBody=%v", gotContentLength, hadGetBody.Load())
		}
	})

	t.Run("do_non_empty_clones_request_and_body_without_aliasing", func(t *testing.T) {
		t.Parallel()
		body := []byte(`{"id":"original"}`)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://provider.test/v1", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Caller", "before")

		returned := make(chan struct{})
		readDone := make(chan string, 1)
		cl := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			r.Header.Set("Cookie", "injected=1")
			go func() {
				<-returned
				raw, _ := io.ReadAll(r.Body)
				readDone <- string(raw) + "|" + r.Header.Get("X-Caller")
			}()
			return nil, errors.New("early cancel")
		})}

		if _, err := DoNonEmpty(cl, req, body, 64); !errors.Is(err, ErrUnconfirmed) {
			t.Fatalf("DoNonEmpty = %v, want ErrUnconfirmed", err)
		}
		req.Header.Set("X-Caller", "after")
		body[0] = 'X'
		close(returned)

		got := <-readDone
		if got != `{"id":"original"}|before` {
			t.Fatalf("in-flight reader observed caller mutation: %q", got)
		}
		if req.Header.Get("Cookie") != "" {
			t.Fatalf("caller request Header was mutated by transport: Cookie=%q", req.Header.Get("Cookie"))
		}
	})
}
