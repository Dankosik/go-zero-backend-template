package httpprovider_test

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/httpprovider"
	"example.com/backend/examples/payments/provider"
	jobs "example.com/backend/internal/platform/jobs/enqueue"
)

func sampleChargeRequest() provider.ChargeRequest {
	return provider.ChargeRequest{
		PaymentID:     "10000000-0000-7000-8000-000000000051",
		ReservationID: "10000000-0000-4000-8000-000000000052",
		AmountMinor:   4200,
		Currency:      "USD",
		PaymentToken:  "tok_synth_test",
		AttemptID:     "10000000-0000-7000-8000-000000000053",
	}
}

func newLocalTLSServer(t *testing.T, enableHTTP2 bool, h http.Handler) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(h)
	srv.EnableHTTP2 = enableHTTP2
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func assertProviderError(t *testing.T, err error, wantKind provider.OutcomeKind, wantCode error, canaries ...string) {
	t.Helper()
	pe, ok := errors.AsType[*provider.Error](err)
	if !ok || pe.Kind != wantKind || !errors.Is(err, wantCode) {
		t.Fatalf("got error %v (ok=%v), want kind=%v code=%v", err, ok, wantKind, wantCode)
	}
	for _, secret := range canaries {
		if secret != "" && strings.Contains(err.Error(), secret) {
			t.Fatalf("error %q leaked canary %q", err.Error(), secret)
		}
	}
}

func TestClientBaseURLPortValidation(t *testing.T) {
	srv := newLocalTLSServer(t, false, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	caPath, keyPath := testTLSFiles(t, srv, "port-check-secret")

	for name, rawURL := range map[string]string{
		"trailing_colon":      "https://api.example.test:",
		"ipv6_trailing_colon": "https://[::1]:",
		"zero_port":           "https://api.example.test:0",
		"leading_zero":        "https://api.example.test:0443",
		"overflow_port":       "https://api.example.test:99999",
		"non_numeric":         "https://api.example.test:https",
		"nbsp_whitespace":     "https://api.example.test\u00a0/pay",
	} {
		t.Run("reject_"+name, func(t *testing.T) {
			if _, err := httpprovider.New(httpprovider.Config{
				BaseURL:    rawURL,
				AccountID:  "merchant-01",
				APIKeyFile: keyPath,
				CAFile:     caPath,
			}); !errors.Is(err, jobs.ErrConfig) {
				t.Fatalf("BaseURL %q got %v, want ErrConfig", rawURL, err)
			}
		})
	}

	const keyCanary = "key-ctl-marker"
	for name, rawKey := range map[string]string{
		"del": keyCanary + "\x7fval\n",
		"esc": keyCanary + "\x1bval\n",
		"soh": keyCanary + "\x01val\n",
		"tab": keyCanary + "\tval\n",
	} {
		t.Run("reject_api_key_control_"+name, func(t *testing.T) {
			badKeyPath := filepath.Join(t.TempDir(), "api.key")
			if err := os.WriteFile(badKeyPath, []byte(rawKey), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := httpprovider.New(httpprovider.Config{
				BaseURL:    srv.URL,
				AccountID:  "merchant-01",
				APIKeyFile: badKeyPath,
				CAFile:     caPath,
			}); !errors.Is(err, jobs.ErrConfig) || strings.Contains(err.Error(), keyCanary) {
				t.Fatalf("apiKey %s got %v, want ErrConfig without disclosure", name, err)
			}
		})
	}

	valid, err := httpprovider.New(httpprovider.Config{
		BaseURL:    "HTTPS://API.EXAMPLE.TEST:8443/pay/",
		AccountID:  "merchant-01",
		APIKeyFile: keyPath,
		CAFile:     caPath,
	})
	if err != nil {
		t.Fatalf("valid explicit port URL rejected: %v", err)
	}
	t.Cleanup(valid.CloseIdleConnections)
	if got := valid.Capabilities().DedupeScope; got != "simpay|https://api.example.test:8443/pay|merchant-01" {
		t.Fatalf("DedupeScope = %q, want normalized scope", got)
	}

	t.Run("client_redacts_api_key_in_formatting_and_slog", func(t *testing.T) {
		var nilClient *httpprovider.Client
		var logBuf, jsonBuf strings.Builder
		slog.New(slog.NewTextHandler(&logBuf, nil)).Info("client", "ptr", valid, "val", *valid, "nil", nilClient)
		slog.New(slog.NewJSONHandler(&jsonBuf, nil)).Info("client", "ptr", valid, "val", *valid, "nil", nilClient)
		if !strings.Contains(jsonBuf.String(), `"ptr":"[redacted]"`) || !strings.Contains(jsonBuf.String(), `"nil":"[redacted]"`) || strings.Contains(jsonBuf.String(), "LogValue") {
			t.Fatalf("unexpected slog JSON redaction output: %q", jsonBuf.String())
		}
		for surface, rendered := range map[string]string{
			"string":    valid.String(),
			"plusv":     fmt.Sprintf("%+v", valid),
			"sharp":     fmt.Sprintf("%#v", valid),
			"valv":      fmt.Sprintf("%+v", *valid),
			"valsharp":  fmt.Sprintf("%#v", *valid),
			"slog_text": logBuf.String(),
			"slog_json": jsonBuf.String(),
		} {
			if strings.Contains(rendered, "port-check-secret") {
				t.Fatalf("%s leaked apiKey: %q", surface, rendered)
			}
		}
	})

	validIPv6, err := httpprovider.New(httpprovider.Config{
		BaseURL:    "https://[::1]:8443/pay/",
		AccountID:  "merchant-01",
		APIKeyFile: keyPath,
		CAFile:     caPath,
	})
	if err != nil {
		t.Fatalf("valid IPv6 port URL rejected: %v", err)
	}
	t.Cleanup(validIPv6.CloseIdleConnections)
	if got := validIPv6.Capabilities().DedupeScope; got != "simpay|https://[::1]:8443/pay|merchant-01" {
		t.Fatalf("IPv6 DedupeScope = %q, want normalized scope", got)
	}
}

func TestClientPreSendAndPostConnectClassification(t *testing.T) {
	const apiKey = "test-pay-marker"
	req := sampleChargeRequest()

	t.Run("pre_canceled_context_before_do_is_pre_send_zero_hits", func(t *testing.T) {
		var hits atomic.Int32
		srv := newLocalTLSServer(t, false, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		ca, key := testTLSFiles(t, srv, apiKey)
		cl, err := httpprovider.New(httpprovider.Config{
			BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: key, CAFile: ca,
		})
		if err != nil {
			t.Fatal(err)
		}
		out, err := cl.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = out.Send(canceledCtx)
		assertProviderError(t, err, provider.OutcomeUnavailablePreSend, payenqueue.ErrProviderUnavailable, apiKey, req.PaymentToken)
		if hits.Load() != 0 {
			t.Fatalf("pre-canceled send hit server %d times, want 0", hits.Load())
		}
	})

	t.Run("nil_context_does_not_panic", func(t *testing.T) {
		srv := newLocalTLSServer(t, false, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		ca, key := testTLSFiles(t, srv, apiKey)
		cl, err := httpprovider.New(httpprovider.Config{
			BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: key, CAFile: ca,
		})
		if err != nil {
			t.Fatal(err)
		}
		out, err := cl.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		var nilCtx context.Context
		_, sendErr := out.Send(nilCtx)
		assertProviderError(t, sendErr, provider.OutcomeRejectedPermanent, payenqueue.ErrRejected, apiKey, req.PaymentToken)
		_, inqErr := cl.Inquire(nilCtx, req.PaymentID, "")
		assertProviderError(t, inqErr, provider.OutcomeInquiryUnavailable, payenqueue.ErrProviderUnavailable, apiKey)
	})

	t.Run("tls_version_below_1_2_is_pre_send_zero_hits", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		srv.TLS = &tls.Config{
			MinVersion: tls.VersionTLS10,
			MaxVersion: tls.VersionTLS11,
		}
		srv.StartTLS()
		t.Cleanup(srv.Close)

		ca, key := testTLSFiles(t, srv, apiKey)
		cl, err := httpprovider.New(httpprovider.Config{
			BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: key, CAFile: ca,
		})
		if err != nil {
			t.Fatal(err)
		}
		out, err := cl.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		_, err = out.Send(t.Context())
		assertProviderError(t, err, provider.OutcomeUnavailablePreSend, payenqueue.ErrProviderUnavailable, apiKey, req.PaymentToken)
		if hits.Load() != 0 {
			t.Fatalf("TLS 1.1 server received %d hits, want 0", hits.Load())
		}
	})

	t.Run("tls_handshake_abort_is_pre_send", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		go func() {
			for {
				conn, acceptErr := ln.Accept()
				if acceptErr != nil {
					return
				}
				_ = conn.Close()
			}
		}()

		dummy := newLocalTLSServer(t, false, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		ca, key := testTLSFiles(t, dummy, apiKey)
		cl, err := httpprovider.New(httpprovider.Config{
			BaseURL: "https://" + ln.Addr().String(), AccountID: "merchant-01", APIKeyFile: key, CAFile: ca,
		})
		if err != nil {
			t.Fatal(err)
		}
		out, err := cl.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		_, err = out.Send(t.Context())
		assertProviderError(t, err, provider.OutcomeUnavailablePreSend, payenqueue.ErrProviderUnavailable, apiKey, req.PaymentToken)
	})

	t.Run("plain_http_and_tls_handshake_timeout_vs_cancel_during_tls_handshake", func(t *testing.T) {
		var plainHits atomic.Int32
		plainSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			plainHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(plainSrv.Close)

		dummy := newLocalTLSServer(t, false, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		ca, key := testTLSFiles(t, dummy, apiKey)
		plainCl, err := httpprovider.New(httpprovider.Config{
			BaseURL: "https://" + strings.TrimPrefix(plainSrv.URL, "http://"), AccountID: "merchant-01", APIKeyFile: key, CAFile: ca,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(plainCl.CloseIdleConnections)
		plainOut, err := plainCl.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		_, err = plainOut.Send(t.Context())
		assertProviderError(t, err, provider.OutcomeUnavailablePreSend, payenqueue.ErrProviderUnavailable, apiKey, req.PaymentToken)
		if plainHits.Load() != 0 {
			t.Fatalf("plain HTTP server received %d hits, want 0", plainHits.Load())
		}

		stallLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		stopStall := make(chan struct{})
		t.Cleanup(func() {
			close(stopStall)
			_ = stallLn.Close()
		})
		go func() {
			for {
				conn, acceptErr := stallLn.Accept()
				if acceptErr != nil {
					return
				}
				go func(c net.Conn) {
					defer c.Close()
					<-stopStall
				}(conn)
			}
		}()

		stallCl, err := httpprovider.New(httpprovider.Config{
			BaseURL: "https://" + stallLn.Addr().String(), AccountID: "merchant-01", APIKeyFile: key, CAFile: ca, RequestTimeoutMillis: 2500,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(stallCl.CloseIdleConnections)
		stallOut, err := stallCl.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		_, err = stallOut.Send(t.Context())
		assertProviderError(t, err, provider.OutcomeUnavailablePreSend, payenqueue.ErrProviderUnavailable, apiKey, req.PaymentToken)

		for i := range 10 {
			cancelCtx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
			_, err := stallOut.Send(cancelCtx)
			cancel()
			assertProviderError(t, err, provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed, apiKey, req.PaymentToken)
			_ = i
		}
	})

	for _, proto := range []struct {
		name        string
		enableHTTP2 bool
	}{
		{name: "http1", enableHTTP2: false},
		{name: "http2", enableHTTP2: true},
	} {
		t.Run("cancel_after_got_conn_is_unconfirmed_"+proto.name, func(t *testing.T) {
			srv := newLocalTLSServer(t, proto.enableHTTP2, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.ReadAll(r.Body)
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(`{"charges":[]}`))
					return
				}
				select {
				case <-r.Context().Done():
				case <-time.After(2 * time.Second):
				}
			}))
			ca, key := testTLSFiles(t, srv, apiKey)
			cl, err := httpprovider.New(httpprovider.Config{
				BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: key, CAFile: ca, RequestTimeoutMillis: 1000,
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := cl.Inquire(t.Context(), req.PaymentID, ""); err != nil {
				t.Fatalf("warmup Inquire failed: %v", err)
			}
			out, err := cl.PrepareCharge(req)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			traceCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
				GotConn: func(httptrace.GotConnInfo) {
					cancel()
				},
			})
			_, err = out.Send(traceCtx)
			assertProviderError(t, err, provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed, apiKey, req.PaymentToken)
		})
	}

	t.Run("post_tls_handshake_immediate_close_is_unconfirmed", func(t *testing.T) {
		certSrv := newLocalTLSServer(t, false, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		tlsCert := certSrv.TLS.Certificates[0]
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		tlsLn := tls.NewListener(ln, &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{tlsCert},
		})
		go func() {
			for {
				conn, acceptErr := tlsLn.Accept()
				if acceptErr != nil {
					return
				}
				if tc, ok := conn.(*tls.Conn); ok {
					_ = tc.HandshakeContext(context.Background())
				}
				_ = conn.Close()
			}
		}()

		ca, key := testTLSFiles(t, certSrv, apiKey)
		cl, err := httpprovider.New(httpprovider.Config{
			BaseURL: "https://" + ln.Addr().String(), AccountID: "merchant-01", APIKeyFile: key, CAFile: ca, RequestTimeoutMillis: 1000,
		})
		if err != nil {
			t.Fatal(err)
		}
		out, err := cl.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		_, err = out.Send(t.Context())
		assertProviderError(t, err, provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed, apiKey, req.PaymentToken)
	})

	t.Run("cancel_after_server_reads_post_body_is_unconfirmed_single_post", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var postHits atomic.Int32
		srv := newLocalTLSServer(t, false, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			raw, readErr := io.ReadAll(r.Body)
			if readErr != nil || r.Method != http.MethodPost || !strings.Contains(string(raw), req.PaymentID) {
				t.Errorf("unexpected POST: err=%v method=%s body=%s", readErr, r.Method, raw)
			}
			postHits.Add(1)
			cancel()
			panic(http.ErrAbortHandler)
		}))
		ca, key := testTLSFiles(t, srv, apiKey)
		cl, err := httpprovider.New(httpprovider.Config{
			BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: key, CAFile: ca, RequestTimeoutMillis: 1000,
		})
		if err != nil {
			t.Fatal(err)
		}
		out, err := cl.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		_, err = out.Send(ctx)
		assertProviderError(t, err, provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed, apiKey, req.PaymentToken)
		if postHits.Load() != 1 {
			t.Fatalf("postHits = %d, want 1", postHits.Load())
		}
	})

	t.Run("http2_reused_conn_closed_then_dial_refused_is_unconfirmed", func(t *testing.T) {
		var sawH2 atomic.Bool
		srv := newLocalTLSServer(t, true, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.ProtoMajor == 2 {
				sawH2.Store(true)
			}
			_, _ = w.Write([]byte(`{"charges":[]}`))
		}))
		ca, key := testTLSFiles(t, srv, apiKey)
		cl, err := httpprovider.New(httpprovider.Config{
			BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: key, CAFile: ca, RequestTimeoutMillis: 1000,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cl.Inquire(t.Context(), req.PaymentID, ""); err != nil {
			t.Fatalf("warmup H2 Inquire failed: %v", err)
		}
		if !sawH2.Load() {
			t.Fatal("expected HTTP/2 negotiation during warmup")
		}
		srv.Close()
		out, err := cl.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		var getConns, gotConns atomic.Int32
		traceCtx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
			GetConn: func(string) { getConns.Add(1) },
			GotConn: func(httptrace.GotConnInfo) { gotConns.Add(1) },
		})
		_, err = out.Send(traceCtx)
		if getConns.Load() < 2 && gotConns.Load() == 0 {
			t.Fatalf("expected multi-attempt H2 retry or GotConn before dial error, got getConns=%d gotConns=%d", getConns.Load(), gotConns.Load())
		}
		assertProviderError(t, err, provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed, apiKey, req.PaymentToken)
	})
}

func TestClientCloseIdleConnections(t *testing.T) {
	var nilClient *httpprovider.Client
	nilClient.CloseIdleConnections()

	const apiKey = "test-idle-marker"
	closedCh := make(chan struct{}, 4)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"charges":[]}`))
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

	ca, key := testTLSFiles(t, srv, apiKey)
	cl, err := httpprovider.New(httpprovider.Config{
		BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: key, CAFile: ca,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Inquire(t.Context(), sampleChargeRequest().PaymentID, ""); err != nil {
		t.Fatalf("warmup Inquire failed: %v", err)
	}
	cl.CloseIdleConnections()

	select {
	case <-closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("CloseIdleConnections did not close the idle TLS connection")
	}
}

func TestClientProtocolsKeepAliveAndSinglePost(t *testing.T) {
	const apiKey = "test-proto-marker"
	req := sampleChargeRequest()

	for _, tc := range []struct {
		name        string
		enableHTTP2 bool
		wantProto   int
		reuseConn   bool
	}{
		{name: "fresh_http1_drop_after_accept", enableHTTP2: false, wantProto: 1, reuseConn: false},
		{name: "reused_http1_drop_after_accept", enableHTTP2: false, wantProto: 1, reuseConn: true},
		{name: "fresh_http2_drop_after_accept", enableHTTP2: true, wantProto: 2, reuseConn: false},
		{name: "reused_http2_drop_after_accept", enableHTTP2: true, wantProto: 2, reuseConn: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				postHits   atomic.Int32
				mu         sync.Mutex
				addrs      []string
				gotProto   int
				gotIdemKey string
				gotAttempt string
				gotAuth    string
			)
			srv := newLocalTLSServer(t, tc.enableHTTP2, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				addrs = append(addrs, r.RemoteAddr)
				mu.Unlock()
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(`{"charges":[]}`))
					return
				}
				_, _ = io.ReadAll(r.Body)
				mu.Lock()
				gotProto = r.ProtoMajor
				gotIdemKey = r.Header.Get("Idempotency-Key")
				gotAttempt = r.Header.Get("X-Attempt-Id")
				gotAuth = r.Header.Get("Authorization")
				mu.Unlock()
				if postHits.Add(1) == 1 {
					if !tc.enableHTTP2 {
						hj, ok := w.(http.Hijacker)
						if !ok {
							t.Error("hijack unsupported")
							return
						}
						conn, _, err := hj.Hijack()
						if err != nil {
							t.Error(err)
							return
						}
						_ = conn.Close()
						return
					}
					panic(http.ErrAbortHandler)
				}
				_, _ = w.Write([]byte(`{"id":"chg-dup","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"}`))
			}))
			ca, key := testTLSFiles(t, srv, apiKey)
			cl, err := httpprovider.New(httpprovider.Config{
				BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: key, CAFile: ca, RequestTimeoutMillis: 1000,
			})
			if err != nil {
				t.Fatal(err)
			}
			if tc.reuseConn {
				if _, err := cl.Inquire(t.Context(), req.PaymentID, ""); err != nil {
					t.Fatalf("warmup Inquire failed: %v", err)
				}
			}
			out, err := cl.PrepareCharge(req)
			if err != nil {
				t.Fatal(err)
			}
			_, err = out.Send(t.Context())
			assertProviderError(t, err, provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed, apiKey, req.PaymentToken)
			if postHits.Load() != 1 {
				t.Fatalf("provider received %d POSTs, want 1", postHits.Load())
			}
			mu.Lock()
			defer mu.Unlock()
			if gotProto != tc.wantProto {
				t.Fatalf("POST protocol major = %d, want %d", gotProto, tc.wantProto)
			}
			if gotIdemKey != req.PaymentID || gotAttempt != req.AttemptID || gotAuth != "Bearer "+apiKey {
				t.Fatalf("POST headers mismatch: idem=%q attempt=%q authOK=%v", gotIdemKey, gotAttempt, gotAuth == "Bearer "+apiKey)
			}
			if tc.reuseConn && (len(addrs) != 2 || addrs[0] != addrs[1]) {
				t.Fatalf("expected reused connection, got client addrs %v", addrs)
			}
		})
	}

	for _, tc := range []struct {
		name        string
		enableHTTP2 bool
		wantProto   int
	}{
		{name: "positive_control_http1", enableHTTP2: false, wantProto: 1},
		{name: "positive_control_http2", enableHTTP2: true, wantProto: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotProto atomic.Int32
			req := req
			req.PaymentToken = "tok_synth_<&>"
			const body = `{"merchant_ref":"10000000-0000-7000-8000-000000000051","reservation_ref":"10000000-0000-4000-8000-000000000052","amount_minor":4200,"currency":"USD","payment_token":"tok_synth_\u003c\u0026\u003e"}`
			srv := newLocalTLSServer(t, tc.enableHTTP2, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotProto.Store(int32(r.ProtoMajor))
				if r.Method == http.MethodPost {
					if r.ContentLength <= 0 {
						t.Errorf("POST ContentLength = %d, want > 0", r.ContentLength)
					}
					if !tc.enableHTTP2 && len(r.TransferEncoding) != 0 {
						t.Errorf("HTTP/1.1 POST used Transfer-Encoding %v, want explicit Content-Length", r.TransferEncoding)
					}
					raw, err := io.ReadAll(r.Body)
					if err != nil || string(raw) != body || r.Header.Get("Idempotency-Key") != req.PaymentID {
						t.Error("charge payload or key changed")
					}
					w.Header().Set("Idempotent-Replayed", "true")
					w.WriteHeader(http.StatusCreated)
					_, _ = w.Write([]byte(`{"id":"chg-ok-1","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded","settled_at":"2026-12-23T12:00:00Z","extra":{"ref":1}}`))
					return
				}
				_, _ = w.Write([]byte(`{"charges":[{"id":"chg-ok-1","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded","settled_at":"2026-12-23T12:00:00Z","extra":{"ref":1}}],"page":1}`))
			}))
			ca, key := testTLSFiles(t, srv, apiKey)
			cl, err := httpprovider.New(httpprovider.Config{
				BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: key, CAFile: ca, RequestTimeoutMillis: 1000,
			})
			if err != nil {
				t.Fatal(err)
			}
			out, err := cl.PrepareCharge(req)
			if err != nil {
				t.Fatal(err)
			}
			if out.RequestSHA256 != sha256.Sum256([]byte(req.PaymentID+"\x00"+body)) {
				t.Fatal("request hash does not cover the original key, separator and body")
			}
			res, err := out.Send(t.Context())
			if err != nil || res.ProviderChargeID != "chg-ok-1" || !res.Replayed || res.Status != provider.StatusSucceeded {
				t.Fatalf("charge got res=%+v err=%v", res, err)
			}
			if int(gotProto.Load()) != tc.wantProto {
				t.Fatalf("charge protocol major = %d, want %d", gotProto.Load(), tc.wantProto)
			}
			inq, err := cl.Inquire(t.Context(), req.PaymentID, "")
			if err != nil || !inq.Found || inq.Charge.ProviderChargeID != "chg-ok-1" {
				t.Fatalf("inquire got res=%+v err=%v", inq, err)
			}
		})
	}
}

func TestClientCrossServerRedirectAndProxyIsolation(t *testing.T) {
	const (
		apiKey         = "test-redir-marker"
		locationCanary = "loc-marker-test"
	)
	req := sampleChargeRequest()

	t.Run("cross_server_redirects_never_hit_target_or_leak_payment_data", func(t *testing.T) {
		var trapHits atomic.Int32
		trapSrv := newLocalTLSServer(t, false, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			trapHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		for _, statusCode := range []int{http.StatusFound, http.StatusTemporaryRedirect} {
			var originHits atomic.Int32
			location := trapSrv.URL + "/capture?leak=" + locationCanary
			originSrv := newLocalTLSServer(t, false, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.ReadAll(r.Body)
				originHits.Add(1)
				w.Header().Set("Location", location)
				w.WriteHeader(statusCode)
				_, _ = w.Write([]byte(`{"code":"redirect","secret":"` + locationCanary + `"}`))
			}))
			ca, key := testTLSFiles(t, originSrv, apiKey)
			cl, err := httpprovider.New(httpprovider.Config{
				BaseURL: originSrv.URL, AccountID: "merchant-01", APIKeyFile: key, CAFile: ca,
			})
			if err != nil {
				t.Fatal(err)
			}
			out, err := cl.PrepareCharge(req)
			if err != nil {
				t.Fatal(err)
			}
			_, postErr := out.Send(t.Context())
			assertProviderError(t, postErr, provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed, apiKey, req.PaymentToken, locationCanary, trapSrv.URL)

			_, inqErr := cl.Inquire(t.Context(), req.PaymentID, "")
			assertProviderError(t, inqErr, provider.OutcomeInquiryUnavailable, payenqueue.ErrProviderUnavailable, apiKey, req.PaymentToken, locationCanary, trapSrv.URL)

			if originHits.Load() != 2 || trapHits.Load() != 0 {
				t.Fatalf("status %d: originHits=%d trapHits=%d, want 2 and 0", statusCode, originHits.Load(), trapHits.Load())
			}
		}
	})

	t.Run("https_proxy_environment_is_ignored", func(t *testing.T) {
		var proxyHits, originHits atomic.Int32
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			proxyHits.Add(1)
			w.WriteHeader(http.StatusForbidden)
		}))
		t.Cleanup(proxySrv.Close)
		t.Setenv("HTTPS_PROXY", proxySrv.URL)
		t.Setenv("https_proxy", proxySrv.URL)
		t.Setenv("NO_PROXY", "")
		t.Setenv("no_proxy", "")

		originSrv := newLocalTLSServer(t, false, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			originHits.Add(1)
			_, _ = w.Write([]byte(`{"id":"chg-direct","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"}`))
		}))
		ca, key := testTLSFiles(t, originSrv, apiKey)

		cl, err := httpprovider.New(httpprovider.Config{
			BaseURL: originSrv.URL, AccountID: "merchant-01", APIKeyFile: key, CAFile: ca,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cl.CloseIdleConnections)
		out, err := cl.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		res, err := out.Send(t.Context())
		if err != nil || res.ProviderChargeID != "chg-direct" {
			t.Fatalf("direct send under HTTPS_PROXY got res=%+v err=%v", res, err)
		}
		if proxyHits.Load() != 0 || originHits.Load() != 1 {
			t.Fatalf("proxyHits=%d originHits=%d, want 0 and 1", proxyHits.Load(), originHits.Load())
		}
	})
}

func TestClientTimeoutsOversizedAndRecovery(t *testing.T) {
	const (
		apiKey     = "test-time-marker"
		bodyCanary = "private-body-marker"
	)
	req := sampleChargeRequest()

	var mode atomic.Int32
	stopCh := make(chan struct{})
	const maxReplyBytes = 32 << 10
	paddedJSON := func(prefix, suffix string, total int) []byte {
		return []byte(prefix + strings.Repeat("z", total-len(prefix)-len(suffix)) + suffix)
	}
	postPrefix := `{"id":"chg-big","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded","pad":"`
	postSuffix := `"}`
	getPrefix := `{"charges":[` + postPrefix
	getSuffix := `"}]}`
	srv := newLocalTLSServer(t, false, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		switch mode.Load() {
		case 1:
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodGet {
				_, _ = w.Write(paddedJSON(getPrefix, getSuffix, maxReplyBytes+1))
				return
			}
			_, _ = w.Write(paddedJSON(postPrefix, postSuffix, maxReplyBytes+1))
		case 5:
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodGet {
				_, _ = w.Write(paddedJSON(getPrefix, getSuffix, maxReplyBytes))
				return
			}
			_, _ = w.Write(paddedJSON(postPrefix, postSuffix, maxReplyBytes))
		case 2:
			select {
			case <-r.Context().Done():
			case <-stopCh:
			}
		case 3:
			w.Header().Set("Content-Length", "16")
			w.WriteHeader(http.StatusOK)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-stopCh:
			}
		case 4:
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte(`{"error":"` + bodyCanary + `"}`))
		default:
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(`{"charges":[{"id":"chg-after","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"id":"chg-after","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"}`))
		}
	}))
	t.Cleanup(func() { close(stopCh) })

	ca, key := testTLSFiles(t, srv, apiKey)
	cl, err := httpprovider.New(httpprovider.Config{
		BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: key, CAFile: ca, RequestTimeoutMillis: 150,
	})
	if err != nil {
		t.Fatal(err)
	}
	out, err := cl.PrepareCharge(req)
	if err != nil {
		t.Fatal(err)
	}

	mode.Store(5)
	res, err := out.Send(t.Context())
	if err != nil || res.ProviderChargeID != "chg-big" {
		t.Fatalf("exact 32 KiB POST reply = %+v, %v", res, err)
	}
	inq, err := cl.Inquire(t.Context(), req.PaymentID, "")
	if err != nil || !inq.Found || inq.Charge.ProviderChargeID != "chg-big" {
		t.Fatalf("exact 32 KiB GET reply = %+v, %v", inq, err)
	}

	mode.Store(1)
	_, err = out.Send(t.Context())
	assertProviderError(t, err, provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed, apiKey, req.PaymentToken)
	_, err = cl.Inquire(t.Context(), req.PaymentID, "")
	assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply, apiKey)

	mode.Store(2)
	start := time.Now()
	_, err = out.Send(t.Context())
	assertProviderError(t, err, provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed, apiKey, req.PaymentToken)
	if time.Since(start) > time.Second {
		t.Fatalf("header timeout POST took %v", time.Since(start))
	}
	start = time.Now()
	_, err = cl.Inquire(t.Context(), req.PaymentID, "")
	assertProviderError(t, err, provider.OutcomeInquiryUnavailable, payenqueue.ErrProviderUnavailable, apiKey)
	if time.Since(start) > time.Second {
		t.Fatalf("header timeout GET took %v", time.Since(start))
	}

	mode.Store(3)
	start = time.Now()
	_, err = out.Send(t.Context())
	assertProviderError(t, err, provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed, apiKey, req.PaymentToken)
	if time.Since(start) > time.Second {
		t.Fatalf("stalled body POST took %v", time.Since(start))
	}
	start = time.Now()
	_, err = cl.Inquire(t.Context(), req.PaymentID, "")
	assertProviderError(t, err, provider.OutcomeInquiryUnavailable, payenqueue.ErrProviderUnavailable, apiKey)
	if time.Since(start) > time.Second {
		t.Fatalf("stalled body GET took %v", time.Since(start))
	}

	mode.Store(4)
	_, err = out.Send(t.Context())
	assertProviderError(t, err, provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed, apiKey, req.PaymentToken, bodyCanary)

	mode.Store(0)
	res, err = out.Send(t.Context())
	if err != nil || res.ProviderChargeID != "chg-after" || res.AmountMinor != 4200 || res.Currency != "USD" {
		t.Fatalf("subsequent charge after failures = %+v, %v", res, err)
	}
	inq, err = cl.Inquire(t.Context(), req.PaymentID, "")
	if err != nil || !inq.Found || inq.Charge.ProviderChargeID != "chg-after" {
		t.Fatalf("subsequent inquire after failures = %+v, %v", inq, err)
	}
}

func TestClientInquireClassificationsAndValidation(t *testing.T) {
	const (
		apiKey     = "test-inq-marker"
		bodyCanary = "raw-inq-body-marker"
	)
	req := sampleChargeRequest()

	var (
		mu      sync.Mutex
		handler http.HandlerFunc
	)
	setHandler := func(h http.HandlerFunc) {
		mu.Lock()
		handler = h
		mu.Unlock()
	}
	srv := newLocalTLSServer(t, false, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		h := handler
		mu.Unlock()
		h(w, r)
	}))
	ca, key := testTLSFiles(t, srv, apiKey)
	cl, err := httpprovider.New(httpprovider.Config{
		BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: key, CAFile: ca,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.CloseIdleConnections)

	t.Run("ambiguous_charge_evidence", func(t *testing.T) {
		out, err := cl.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		for name, fields := range map[string]string{
			"false_decline":  `"id":"chg-1","status":"succeeded","status":"declined","decline_code":"declined"`,
			"false_success":  `"id":"chg-1","status":"declined","status":"succeeded"`,
			"escaped_id":     `"id":"chg-other","i\u0064":"chg-1","status":"succeeded"`,
			"conflicting_id": `"id":"chg-1","id":"chg-other","status":"succeeded"`,
			"slash":          `"id":"chg/1","status":"processing"`,
			"backslash":      `"id":"chg\\1","status":"processing"`,
			"fragment":       `"id":"chg#1","status":"succeeded"`,
			"query":          `"id":"chg?1","status":"declined","decline_code":"declined"`,
			"dot":            `"id":".","status":"processing"`,
			"parent":         `"id":"..","status":"processing"`,
		} {
			t.Run(name, func(t *testing.T) {
				setHandler(func(w http.ResponseWriter, r *http.Request) {
					body := `{` + fields + `,"merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD"}`
					if r.URL.Query().Has("merchant_ref") {
						body = `{"charges":[` + body + `]}`
					}
					_, _ = w.Write([]byte(body))
				})
				post, postErr := out.Send(t.Context())
				ref, refErr := cl.Inquire(t.Context(), req.PaymentID, "")
				id, idErr := cl.Inquire(t.Context(), req.PaymentID, "chg-1")
				verified, verifyErr := cl.VerifyCharge(t.Context(), req.PaymentID, "chg-1")
				if post.Status != "" || ref.Found || id.Found || verified.Status != "" {
					t.Error("ambiguous charge produced an outcome")
				}
				for _, got := range []error{postErr, refErr, idErr, verifyErr} {
					assertProviderError(t, got, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply)
				}
			})
		}
	})

	t.Run("ambiguous_absence", func(t *testing.T) {
		for status, body := range map[int]string{
			http.StatusOK:       `{"charges":[{"id":"chg-1"}],"charges":[]}`,
			http.StatusNotFound: `{"code":"unknown","code":"not_found"}`,
		} {
			setHandler(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
				_, _ = w.Write([]byte(body))
			})
			_, err := cl.Inquire(t.Context(), req.PaymentID, "")
			assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply)
		}
	})

	t.Run("ambiguous_refusal", func(t *testing.T) {
		out, err := cl.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		for _, status := range []int{400, 401, 403, 409, 422, 429} {
			t.Run(strconv.Itoa(status), func(t *testing.T) {
				setHandler(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(status)
					_, _ = w.Write([]byte(`{"code":"invalid_card","code":"concurrent_idempotent_request"}`))
				})
				_, err := out.Send(t.Context())
				assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply)
			})
		}
	})

	t.Run("refusal_evidence", func(t *testing.T) {
		out, err := cl.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			status int
			body   string
			kind   provider.OutcomeKind
			code   error
		}{
			{400, "", provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply},
			{422, `{"code":""}`, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply},
			{422, `{"code":"validation_error","detail":"extra"}`, provider.OutcomeRejectedPermanent, payenqueue.ErrRejected},
			{401, "", provider.OutcomeRetryableConfig, payenqueue.ErrAuthOrConfig},
			{403, "forbidden", provider.OutcomeRetryableConfig, payenqueue.ErrAuthOrConfig},
			{409, "", provider.OutcomeConflict, payenqueue.ErrConflict},
			{429, "", provider.OutcomeRateLimited, payenqueue.ErrRateLimited},
			{429, "slow down", provider.OutcomeRateLimited, payenqueue.ErrRateLimited},
		} {
			t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
				setHandler(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, tc.body)
				})
				_, err := out.Send(t.Context())
				assertProviderError(t, err, tc.kind, tc.code)
			})
		}
	})

	t.Run("lost_get_reply_after_reaching_server_is_unavailable_not_absent", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			chargeID string
			wantPath string
		}{
			{name: "by_merchant_ref", chargeID: "", wantPath: "/v1/charges"},
			{name: "by_charge_id", chargeID: "chg-lost-1", wantPath: "/v1/charges/chg-lost-1"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var hits atomic.Int32
				cl.CloseIdleConnections()
				setHandler(func(_ http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodGet || r.URL.Path != tc.wantPath {
						t.Errorf("unexpected GET %s %s", r.Method, r.URL.Path)
					}
					hits.Add(1)
					panic(http.ErrAbortHandler)
				})
				res, err := cl.Inquire(t.Context(), req.PaymentID, tc.chargeID)
				if hits.Load() != 1 || res.Found {
					t.Fatalf("hits=%d found=%v err=%v, want 1 hit and Found=false with error", hits.Load(), res.Found, err)
				}
				assertProviderError(t, err, provider.OutcomeInquiryUnavailable, payenqueue.ErrProviderUnavailable, apiKey)
			})
		}
	})

	t.Run("inquire_status_and_processing_classifications", func(t *testing.T) {
		setHandler(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":"not_found","secret":"` + bodyCanary + `"}`))
		})
		res, err := cl.Inquire(t.Context(), req.PaymentID, "chg-404")
		if err != nil || res.Found {
			t.Fatalf("404 Inquire got res=%+v err=%v, want Found=false nil", res, err)
		}

		setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"chg-proc","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"processing"}`))
		})
		res, err = cl.Inquire(t.Context(), req.PaymentID, "chg-proc")
		if err != nil || !res.Found || res.Charge.Status != provider.StatusProcessing || res.Charge.ProviderChargeID != "chg-proc" {
			t.Fatalf("processing Inquire got res=%+v err=%v", res, err)
		}

		for _, tc := range []struct {
			name     string
			status   int
			wantKind provider.OutcomeKind
			wantCode error
		}{
			{name: "401", status: http.StatusUnauthorized, wantKind: provider.OutcomeInquiryUnavailable, wantCode: payenqueue.ErrAuthOrConfig},
			{name: "403", status: http.StatusForbidden, wantKind: provider.OutcomeInquiryUnavailable, wantCode: payenqueue.ErrAuthOrConfig},
			{name: "429", status: http.StatusTooManyRequests, wantKind: provider.OutcomeInquiryUnavailable, wantCode: payenqueue.ErrRateLimited},
			{name: "503", status: http.StatusServiceUnavailable, wantKind: provider.OutcomeInquiryUnavailable, wantCode: payenqueue.ErrProviderUnavailable},
			{name: "409", status: http.StatusConflict, wantKind: provider.OutcomeConflict, wantCode: payenqueue.ErrConflict},
		} {
			setHandler(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(`{"error":"` + bodyCanary + `"}`))
			})
			_, err := cl.Inquire(t.Context(), req.PaymentID, "")
			assertProviderError(t, err, tc.wantKind, tc.wantCode, apiKey, bodyCanary)
		}
	})

	t.Run("inconsistent_evidence_and_contradictory_decline_code", func(t *testing.T) {
		var badIDHits atomic.Int32
		setHandler(func(w http.ResponseWriter, _ *http.Request) {
			badIDHits.Add(1)
			_, _ = w.Write([]byte(`{"id":"chg-unexpected","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"}`))
		})
		for _, badID := range []string{
			".", "..", "../other", "chg/1", `chg\1`, "chg?x=1", "chg#frag", "chg\nbad", "chg\x7f1", " chg-1",
			strings.Repeat("a", provider.MaxProviderChargeIDBytes+1),
		} {
			_, err := cl.Inquire(t.Context(), req.PaymentID, badID)
			assertProviderError(t, err, provider.OutcomeConflict, payenqueue.ErrConflict, apiKey)
		}
		if badIDHits.Load() != 0 {
			t.Fatalf("invalid providerChargeID sent %d outbound requests, want 0", badIDHits.Load())
		}

		longID := strings.Repeat("c", 200)
		longRef := strings.Repeat("p", 200)
		setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"` + longID + `","merchant_ref":"` + longRef + `","amount_minor":4200,"currency":"USD","status":"succeeded"}`))
		})
		longReq := req
		longReq.PaymentID = longRef
		longOut, err := cl.PrepareCharge(longReq)
		if err != nil {
			t.Fatalf("PrepareCharge 200-byte PaymentID failed: %v", err)
		}
		if res, sendErr := longOut.Send(t.Context()); sendErr != nil || res.ProviderChargeID != longID || res.MerchantRef != longRef {
			t.Fatalf("200-byte charge reply got res=%+v err=%v", res, sendErr)
		}
		if inq, inqErr := cl.Inquire(t.Context(), longRef, longID); inqErr != nil || !inq.Found || inq.Charge.ProviderChargeID != longID {
			t.Fatalf("200-byte Inquire got res=%+v err=%v", inq, inqErr)
		}

		setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"charges":[{"id":"` + strings.Repeat("x", provider.MaxProviderChargeIDBytes+1) + `","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"}]}`))
		})
		_, err = cl.Inquire(t.Context(), req.PaymentID, "")
		assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply, apiKey)

		setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"chg-long-dec","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"declined","decline_code":"` + strings.Repeat("d", provider.MaxDeclineCodeBytes+1) + `"}`))
		})
		_, err = cl.Inquire(t.Context(), req.PaymentID, "chg-long-dec")
		assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply, apiKey)

		setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"chg-other","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"}`))
		})
		_, err = cl.Inquire(t.Context(), req.PaymentID, "chg-wanted")
		assertProviderError(t, err, provider.OutcomeConflict, payenqueue.ErrConflict, apiKey)

		setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"chg-wanted","merchant_ref":"99999999-0000-7000-8000-000000000099","amount_minor":4200,"currency":"USD","status":"succeeded"}`))
		})
		_, err = cl.Inquire(t.Context(), req.PaymentID, "chg-wanted")
		assertProviderError(t, err, provider.OutcomeConflict, payenqueue.ErrConflict, apiKey)

		setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{}`))
		})
		_, err = cl.Inquire(t.Context(), req.PaymentID, "")
		assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply, apiKey)

		for _, status := range []string{"succeeded", "processing"} {
			setHandler(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"id":"chg-contra","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"` + status + `","decline_code":"insufficient_funds"}`))
			})
			_, err := cl.Inquire(t.Context(), req.PaymentID, "chg-contra")
			assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply, apiKey)
		}

		setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"chg-no-code","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"declined"}`))
		})
		_, err = cl.Inquire(t.Context(), req.PaymentID, "chg-no-code")
		assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply, apiKey)
	})

	t.Run("prepare_charge_rejects_control_characters_in_headers", func(t *testing.T) {
		badPaymentID := req
		badPaymentID.PaymentID = "pay\r\nbad"
		_, err := cl.PrepareCharge(badPaymentID)
		assertProviderError(t, err, provider.OutcomeRejectedPermanent, payenqueue.ErrRejected)

		badAttemptID := req
		badAttemptID.AttemptID = "att\r\nbad"
		_, err = cl.PrepareCharge(badAttemptID)
		assertProviderError(t, err, provider.OutcomeRejectedPermanent, payenqueue.ErrRejected)
	})
}
