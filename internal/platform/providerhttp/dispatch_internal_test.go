package providerhttp

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestNewClientTransportDefaultsAndClamping(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		budget    time.Duration
		handshake time.Duration
	}{
		{150 * time.Millisecond, 150 * time.Millisecond},
		{3 * time.Second, time.Second},
	} {
		t.Run(tc.budget.String(), func(t *testing.T) {
			t.Parallel()
			cl, err := NewClient(ClientConfig{Timeout: tc.budget})
			if err != nil {
				t.Fatal(err)
			}
			defer cl.CloseIdleConnections()
			tr, ok := cl.Transport.(*http.Transport)
			if !ok {
				t.Fatalf("transport type = %T, want *http.Transport", cl.Transport)
			}
			if tr.Proxy != nil {
				t.Fatal("expected a direct HTTP transport")
			}
			if tr.TLSClientConfig == nil || tr.TLSClientConfig.MinVersion != tls.VersionTLS12 || !tr.ForceAttemptHTTP2 {
				t.Fatal("expected TLS 1.2 minimum and HTTP/2 support")
			}
			if cl.Timeout != tc.budget || tr.TLSHandshakeTimeout != tc.handshake || tr.ResponseHeaderTimeout != tc.budget {
				t.Fatalf("timeouts: client=%v tls=%v header=%v", cl.Timeout, tr.TLSHandshakeTimeout, tr.ResponseHeaderTimeout)
			}
			if tr.MaxIdleConns != 16 || tr.MaxIdleConnsPerHost != 16 || tr.IdleConnTimeout != 30*time.Second {
				t.Fatalf("idle pool: max=%d perHost=%d idle=%v", tr.MaxIdleConns, tr.MaxIdleConnsPerHost, tr.IdleConnTimeout)
			}
		})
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

	check := func(t *testing.T, events func(*httptrace.ClientTrace, io.Reader), cause, want error) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://api.example.test/v1", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		payload := []byte(`{"ok":true}`)
		cl := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.ContentLength != int64(len(payload)) || r.GetBody != nil {
				t.Errorf("request metadata: contentLength=%d hadGetBody=%v", r.ContentLength, r.GetBody != nil)
			}
			if events != nil {
				events(httptrace.ContextClientTrace(r.Context()), r.Body)
			}
			return nil, cause
		})}
		if _, err := DoNonEmpty(cl, req, payload, 64); !errors.Is(err, want) {
			t.Fatalf("DoNonEmpty returned %v, want %v", err, want)
		}
	}

	t.Run("absence_of_httptrace_never_proves_pre_send", func(t *testing.T) {
		for name, cause := range map[string]error{
			"dial":                                dialErr,
			"dns":                                 dnsErr,
			"x509":                                x509Err,
			"eof":                                 io.EOF,
			"deadline":                            context.DeadlineExceeded,
			"canceled":                            context.Canceled,
			"read_op_error":                       &net.OpError{Op: "read", Net: "tcp", Err: errors.New("reset")},
			"tls_alert_without_handshake_failure": tlsAlertErr,
			"generic":                             errors.New("transport failed"),
		} {
			t.Run(name, func(t *testing.T) {
				check(t, nil, cause, ErrUnconfirmed)
			})
		}
	})

	t.Run("any_post_connect_signal_or_multi_getconn_blocks_pre_send", func(t *testing.T) {
		for name, progress := range map[string]func(*httptrace.ClientTrace, io.Reader){
			"got_conn": func(tr *httptrace.ClientTrace, _ io.Reader) {
				tr.GotConn(httptrace.GotConnInfo{})
			},
			"wrote_header_field": func(tr *httptrace.ClientTrace, _ io.Reader) {
				tr.WroteHeaderField("Authorization", []string{"Bearer x"})
			},
			"wrote_headers": func(tr *httptrace.ClientTrace, _ io.Reader) {
				tr.WroteHeaders()
			},
			"wrote_request": func(tr *httptrace.ClientTrace, _ io.Reader) {
				tr.WroteRequest(httptrace.WroteRequestInfo{})
			},
			"got_first_response_byte": func(tr *httptrace.ClientTrace, _ io.Reader) {
				tr.GotFirstResponseByte()
			},
			"body_read": func(_ *httptrace.ClientTrace, body io.Reader) {
				var buf [1]byte
				_, _ = body.Read(buf[:])
			},
			"tls_succeeded_then_failed": func(tr *httptrace.ClientTrace, _ io.Reader) {
				tr.TLSHandshakeDone(tls.ConnectionState{}, nil)
				tr.TLSHandshakeDone(tls.ConnectionState{}, x509Err)
			},
			"second_getconn_after_write": func(tr *httptrace.ClientTrace, _ io.Reader) {
				tr.GotConn(httptrace.GotConnInfo{Reused: true})
				tr.WroteHeaders()
				tr.GetConn("api.example.test:443")
			},
			"multiple_getconn_without_gotconn": func(tr *httptrace.ClientTrace, _ io.Reader) {
				tr.GetConn("api.example.test:443")
			},
		} {
			t.Run(name, func(t *testing.T) {
				check(t, func(tr *httptrace.ClientTrace, body io.Reader) {
					tr.GetConn("api.example.test:443")
					progress(tr, body)
				}, dialErr, ErrUnconfirmed)
			})
		}
	})

	for _, tc := range []struct {
		name         string
		handshakeErr error
		returned     error
		want         error
	}{
		{name: "dial", returned: dialErr, want: ErrPreSend},
		{name: "dns", returned: dnsErr, want: ErrPreSend},
		{name: "x509_unknown_authority", returned: x509Err, want: ErrPreSend},
		{name: "tls_cert_verification", returned: tlsVerifyErr, want: ErrPreSend},
		{name: "tls_record_header", returned: tlsRecordErr, want: ErrPreSend},
		{name: "scheme_mismatch", returned: http.ErrSchemeMismatch, want: ErrPreSend},
		{name: "tls_handshake_eof", handshakeErr: io.EOF, returned: io.EOF, want: ErrPreSend},
		{name: "tls_handshake_alert", handshakeErr: tlsAlertErr, returned: tlsAlertErr, want: ErrPreSend},
		{name: "tls_handshake_timeout", handshakeErr: tlsTimeoutErr, returned: tlsTimeoutErr, want: ErrPreSend},
		{name: "canceled", handshakeErr: context.Canceled, returned: context.Canceled, want: ErrUnconfirmed},
		{name: "deadline", handshakeErr: context.DeadlineExceeded, returned: context.DeadlineExceeded, want: ErrUnconfirmed},
		{name: "mismatched_error", handshakeErr: io.EOF, returned: errors.New("other error"), want: ErrUnconfirmed},
		{name: "tls_alert_without_handshake_hook", returned: tlsAlertErr, want: ErrUnconfirmed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check(t, func(tr *httptrace.ClientTrace, _ io.Reader) {
				tr.GetConn("api.example.test:443")
				if tc.handshakeErr != nil {
					tr.TLSHandshakeDone(tls.ConnectionState{}, tc.handshakeErr)
				}
			}, tc.returned, tc.want)
		})
	}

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
