package resend_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
)

type dropOnNextReadListener struct {
	net.Listener
	armDrop *atomic.Bool
}

func (l *dropOnNextReadListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &dropOnNextReadConn{Conn: conn, armDrop: l.armDrop}, nil
}

type dropOnNextReadConn struct {
	net.Conn
	armDrop *atomic.Bool
}

func (c *dropOnNextReadConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 && c.armDrop.CompareAndSwap(true, false) {
		_ = c.Close()
		return 0, io.EOF
	}
	return n, err
}

func writeUnrelatedCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "unrelated-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "unrelated_ca.crt")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func sampleProviderRequest(key string) mailworker.ProviderRequest {
	return mailworker.ProviderRequest{
		IdempotencyKey: key,
		To:             "guest@example.test",
		Subject:        "Appointment confirmed",
		Text:           "Plain text confirmation",
		HTML:           "<p>HTML confirmation</p>",
		ReferenceID:    key,
		TemplateTag:    "invitation_v1",
	}
}

func newTestResendClient(t *testing.T, baseURL, caFile, secret string, timeoutMillis int64) *resend.Client {
	t.Helper()
	client, err := resend.New(resend.Config{
		BaseURL:              baseURL,
		AccountID:            "acct-main",
		APIKeyFile:           writeKey(t, secret),
		CAFile:               caFile,
		From:                 "Invitations <no-reply@example.test>",
		RequestTimeoutMillis: timeoutMillis,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func sendWithTrace(ctx context.Context, client *resend.Client, req mailworker.ProviderRequest) (mailworker.SendResult, bool, error) {
	var reused atomic.Bool
	traceCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			if info.Reused {
				reused.Store(true)
			}
		},
	})
	out, err := client.Prepare(req)
	if err != nil {
		return mailworker.SendResult{}, false, err
	}
	res, err := out.Send(traceCtx)
	return res, reused.Load(), err
}

func TestResendTransportFreshVsReusedAndHTTP2LostReply(t *testing.T) {
	const secretCanary = "resendTransportCanary901"

	for _, tc := range []struct {
		name      string
		http2     bool
		warmUp    bool
		wantProto int
	}{
		{name: "fresh_http1_drop_after_accept", http2: false, warmUp: false, wantProto: 1},
		{name: "reused_http1_drop_after_accept_no_hidden_retry", http2: false, warmUp: true, wantProto: 1},
		{name: "fresh_http2_abort_after_accept", http2: true, warmUp: false, wantProto: 2},
		{name: "reused_http2_abort_after_accept_no_hidden_retry", http2: true, warmUp: true, wantProto: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var postHits atomic.Int32
			var accepted atomic.Int32
			var dropNext atomic.Bool
			dropNext.Store(true)

			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.ProtoMajor != tc.wantProto {
					t.Errorf("protocol = HTTP/%d, want HTTP/%d", r.ProtoMajor, tc.wantProto)
				}
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(`{"id":"warm-1","last_event":"delivered"}`))
					return
				}
				_, _ = io.ReadAll(r.Body)
				postHits.Add(1)
				accepted.Add(1)
				if dropNext.CompareAndSwap(true, false) {
					if !tc.http2 {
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
				_, _ = w.Write([]byte(`{"id":"email-after-drop"}`))
			}))
			srv.EnableHTTP2 = tc.http2
			srv.StartTLS()
			t.Cleanup(srv.Close)

			client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)

			if tc.warmUp {
				if _, err := client.Retrieve(t.Context(), "warm-1"); err != nil {
					t.Fatalf("warmup Retrieve failed: %v", err)
				}
			}

			_, reused, err := sendWithTrace(t.Context(), client, sampleProviderRequest("k-"+tc.name))
			se, ok := errors.AsType[*mailworker.SendError](err)
			if !ok || se.Kind != mailworker.OutcomeUnconfirmed || !errors.Is(err, mailworker.ErrUnconfirmed) {
				t.Fatalf("lost reply = %v, want OutcomeUnconfirmed", err)
			}
			if strings.Contains(err.Error(), secretCanary) || strings.Contains(err.Error(), "guest@example.test") {
				t.Fatalf("error leaked sensitive data: %q", err.Error())
			}
			if reused != tc.warmUp {
				t.Fatalf("GotConn.Reused = %v, want %v", reused, tc.warmUp)
			}
			if postHits.Load() != 1 || accepted.Load() != 1 {
				t.Fatalf("provider saw posts=%d accepted=%d, want 1 and 1", postHits.Load(), accepted.Load())
			}

			res, err := sendReq(t, client, sampleProviderRequest("k-next-"+tc.name))
			if err != nil || res.ProviderMessageID != "email-after-drop" {
				t.Fatalf("subsequent independent send = (%+v, %v), want email-after-drop", res, err)
			}
			if postHits.Load() != 2 || accepted.Load() != 2 {
				t.Fatalf("after follow-up send posts=%d accepted=%d, want 2 and 2", postHits.Load(), accepted.Load())
			}
		})
	}

	t.Run("stale_idle_http1_closed_before_post_stays_unconfirmed", func(t *testing.T) {
		var postHits atomic.Int32
		var armDrop atomic.Bool
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(`{"id":"warm-stale","last_event":"delivered"}`))
				return
			}
			postHits.Add(1)
			_, _ = w.Write([]byte(`{"id":"email-stale-ok"}`))
		}))
		srv.Listener = &dropOnNextReadListener{Listener: srv.Listener, armDrop: &armDrop}
		srv.StartTLS()
		t.Cleanup(srv.Close)

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)
		if _, err := client.Retrieve(t.Context(), "warm-stale"); err != nil {
			t.Fatalf("warmup Retrieve failed: %v", err)
		}
		armDrop.Store(true)

		_, reused, err := sendWithTrace(t.Context(), client, sampleProviderRequest("k-stale"))
		se, ok := errors.AsType[*mailworker.SendError](err)
		if !reused || !ok || se.Kind != mailworker.OutcomeUnconfirmed || !errors.Is(err, mailworker.ErrUnconfirmed) || postHits.Load() != 0 {
			t.Fatalf("stale idle drop = (%v, reused=%v, postHits=%d), want OutcomeUnconfirmed on reused conn with 0 handler hits",
				err, reused, postHits.Load())
		}

		res, err := sendReq(t, client, sampleProviderRequest("k-stale-next"))
		if err != nil || res.ProviderMessageID != "email-stale-ok" || postHits.Load() != 1 {
			t.Fatalf("follow-up send after stale idle close = (%+v, %v) postHits=%d", res, err, postHits.Load())
		}
	})

	t.Run("http2_reused_conn_closed_then_dial_refused_stays_unconfirmed", func(t *testing.T) {
		var sawH2 atomic.Bool
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.ProtoMajor == 2 {
				sawH2.Store(true)
			}
			_, _ = w.Write([]byte(`{"id":"warm-h2","last_event":"delivered"}`))
		}))
		srv.EnableHTTP2 = true
		srv.StartTLS()
		t.Cleanup(srv.Close)

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)
		if _, err := client.Retrieve(t.Context(), "warm-h2"); err != nil {
			t.Fatalf("warmup H2 Retrieve failed: %v", err)
		}
		if !sawH2.Load() {
			t.Fatal("expected HTTP/2 negotiation during warmup")
		}
		srv.Close()
		_, _, err := sendWithTrace(t.Context(), client, sampleProviderRequest("k-h2-closed"))
		se, ok := errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnconfirmed || !errors.Is(err, mailworker.ErrUnconfirmed) {
			t.Fatalf("dead H2 reused conn fallback = %v, want OutcomeUnconfirmed", err)
		}
	})
}

func TestResendTransportPreSendRefusalsAndProtocolBounds(t *testing.T) {
	const secretCanary = "resendPreSendCanary902"

	t.Run("pre_canceled_and_expired_context_do_not_contact_server", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			_, _ = w.Write([]byte(`{"id":"unexpected"}`))
		}))
		t.Cleanup(srv.Close)

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)
		out, err := client.Prepare(sampleProviderRequest("k-precancel"))
		if err != nil {
			t.Fatal(err)
		}

		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = out.Send(canceledCtx)
		se, ok := errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnavailable || !errors.Is(err, mailworker.ErrUnavailable) {
			t.Fatalf("pre-canceled send = %v, want OutcomeUnavailable", err)
		}

		expiredCtx, stopExpired := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer stopExpired()
		_, err = out.Send(expiredCtx)
		se, ok = errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnavailable || !errors.Is(err, mailworker.ErrUnavailable) {
			t.Fatalf("pre-expired send = %v, want OutcomeUnavailable", err)
		}
		if hits.Load() != 0 {
			t.Fatalf("server received %d hits on pre-canceled/expired sends, want 0", hits.Load())
		}
	})

	t.Run("cancel_after_server_reads_post_body_stays_unconfirmed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var hits atomic.Int32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, _ = io.ReadAll(r.Body)
			hits.Add(1)
			cancel()
			panic(http.ErrAbortHandler)
		}))
		t.Cleanup(srv.Close)

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)
		out, err := client.Prepare(sampleProviderRequest("k-cancel-after-read"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = out.Send(ctx)
		se, ok := errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnconfirmed || !errors.Is(err, mailworker.ErrUnconfirmed) || hits.Load() != 1 {
			t.Fatalf("cancel after read = %v (hits=%d), want OutcomeUnconfirmed with 1 hit", err, hits.Load())
		}
	})

	t.Run("tls_failures_and_supported_tls_versions", func(t *testing.T) {
		var plainHits atomic.Int32
		plainSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			plainHits.Add(1)
			_, _ = w.Write([]byte(`{"id":"plain"}`))
		}))
		t.Cleanup(plainSrv.Close)

		wrongCA := writeUnrelatedCA(t)

		plainHTTPSURL := "https://" + strings.TrimPrefix(plainSrv.URL, "http://")
		plainClient := newTestResendClient(t, plainHTTPSURL, wrongCA, secretCanary, 1000)
		_, err := sendReq(t, plainClient, sampleProviderRequest("k-plain-http"))
		se, ok := errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnavailable || !errors.Is(err, mailworker.ErrUnavailable) || plainHits.Load() != 0 {
			t.Fatalf("plain HTTP on HTTPS URL = %v (hits=%d), want OutcomeUnavailable with 0 hits", err, plainHits.Load())
		}

		garbageLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = garbageLn.Close() })
		go func() {
			for {
				conn, acceptErr := garbageLn.Accept()
				if acceptErr != nil {
					return
				}
				go func(c net.Conn) {
					defer c.Close()
					_, _ = c.Write([]byte("NOTTLS!\r\n"))
				}(conn)
			}
		}()
		garbageClient := newTestResendClient(t, "https://"+garbageLn.Addr().String(), wrongCA, secretCanary, 1000)
		_, err = sendReq(t, garbageClient, sampleProviderRequest("k-non-tls-record"))
		se, ok = errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnavailable || !errors.Is(err, mailworker.ErrUnavailable) {
			t.Fatalf("non-TLS banner on HTTPS URL = %v, want OutcomeUnavailable", err)
		}

		var wrongCAHits atomic.Int32
		targetTLS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			wrongCAHits.Add(1)
			_, _ = w.Write([]byte(`{"id":"wrong-ca"}`))
		}))
		t.Cleanup(targetTLS.Close)
		wrongCAClient := newTestResendClient(t, targetTLS.URL, wrongCA, secretCanary, 1000)
		_, err = sendReq(t, wrongCAClient, sampleProviderRequest("k-wrong-ca"))
		se, ok = errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnavailable || !errors.Is(err, mailworker.ErrUnavailable) || wrongCAHits.Load() != 0 {
			t.Fatalf("wrong CA = %v (hits=%d), want OutcomeUnavailable with 0 hits", err, wrongCAHits.Load())
		}

		var tls11Hits atomic.Int32
		tls11Srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			tls11Hits.Add(1)
			_, _ = w.Write([]byte(`{"id":"tls11"}`))
		}))
		tls11Srv.TLS = &tls.Config{
			MinVersion: tls.VersionTLS10,
			MaxVersion: tls.VersionTLS11,
		}
		tls11Srv.StartTLS()
		t.Cleanup(tls11Srv.Close)

		tls11Client := newTestResendClient(t, tls11Srv.URL, writeServerCA(t, tls11Srv), secretCanary, 1000)
		_, err = sendReq(t, tls11Client, sampleProviderRequest("k-tls11"))
		se, ok = errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnavailable || !errors.Is(err, mailworker.ErrUnavailable) || tls11Hits.Load() != 0 {
			t.Fatalf("TLS 1.1 server = %v (hits=%d), want OutcomeUnavailable with 0 hits", err, tls11Hits.Load())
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
		stallClient := newTestResendClient(t, "https://"+stallLn.Addr().String(), wrongCA, secretCanary, 2500)
		_, err = sendReq(t, stallClient, sampleProviderRequest("k-tls-stall"))
		se, ok = errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnavailable || !errors.Is(err, mailworker.ErrUnavailable) {
			t.Fatalf("stalled TLS handshake = %v, want OutcomeUnavailable", err)
		}

		for _, ver := range []struct {
			name string
			v    uint16
		}{
			{name: "tls12", v: tls.VersionTLS12},
			{name: "tls13", v: tls.VersionTLS13},
		} {
			t.Run(ver.name, func(t *testing.T) {
				srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.TLS == nil || r.TLS.Version != ver.v {
						t.Errorf("negotiated TLS %x, want %x", r.TLS.Version, ver.v)
					}
					_, _ = w.Write([]byte(`{"id":"email-` + ver.name + `"}`))
				}))
				srv.TLS = &tls.Config{MinVersion: ver.v, MaxVersion: ver.v}
				srv.StartTLS()
				t.Cleanup(srv.Close)

				cl := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)
				res, sendErr := sendReq(t, cl, sampleProviderRequest("k-"+ver.name))
				if sendErr != nil || res.ProviderMessageID != "email-"+ver.name {
					t.Fatalf("%s send = (%+v, %v)", ver.name, res, sendErr)
				}
			})
		}
	})

	t.Run("ignores_proxy_environment_variables", func(t *testing.T) {
		var proxyHits atomic.Int32
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			proxyHits.Add(1)
			w.WriteHeader(http.StatusForbidden)
		}))
		t.Cleanup(proxySrv.Close)

		t.Setenv("HTTPS_PROXY", proxySrv.URL)
		t.Setenv("https_proxy", proxySrv.URL)
		t.Setenv("HTTP_PROXY", proxySrv.URL)
		t.Setenv("http_proxy", proxySrv.URL)
		t.Setenv("NO_PROXY", "")
		t.Setenv("no_proxy", "")

		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"email-direct"}`))
		}))
		t.Cleanup(srv.Close)

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)
		res, err := sendReq(t, client, sampleProviderRequest("k-no-proxy-local"))
		if err != nil || res.ProviderMessageID != "email-direct" || proxyHits.Load() != 0 {
			t.Fatalf("direct send with HTTPS_PROXY = (%+v, %v) proxyHits=%d", res, err, proxyHits.Load())
		}
	})
}

func TestResendTransportRedirectsCorruptOversizedAndRecovery(t *testing.T) {
	const (
		secretCanary   = "resendRedirectSecret903"
		locationCanary = "redirectLocCanary904"
	)

	var targetConns atomic.Int32
	var targetHits atomic.Int32
	var targetSawAuth atomic.Bool
	targetSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		if r.Header.Get("Authorization") != "" || r.Header.Get("Idempotency-Key") != "" {
			targetSawAuth.Store(true)
		}
		_, _ = w.Write([]byte(`{"id":"stolen"}`))
	}))
	targetSrv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			targetConns.Add(1)
		}
	}
	targetSrv.StartTLS()
	t.Cleanup(targetSrv.Close)

	var mode atomic.Int32
	var sameOriginStolen atomic.Int32
	stopStall := make(chan struct{})
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/stolen" {
			sameOriginStolen.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = io.ReadAll(r.Body)
		switch mode.Load() {
		case 1:
			w.Header().Set("Location", targetSrv.URL+"/capture?tok="+locationCanary)
			w.WriteHeader(http.StatusFound)
			_, _ = w.Write([]byte(`{"statusCode":302}`))
		case 2:
			w.Header().Set("Location", targetSrv.URL+"/capture?tok="+locationCanary)
			w.WriteHeader(http.StatusTemporaryRedirect)
			_, _ = w.Write([]byte(`{"statusCode":307}`))
		case 3:
			w.Header().Set("Location", "/stolen")
			w.WriteHeader(http.StatusTemporaryRedirect)
		case 4:
			select {
			case <-r.Context().Done():
			case <-stopStall:
			}
		case 5:
			w.Header().Set("Content-Length", "16")
			w.WriteHeader(http.StatusOK)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-stopStall:
			}
		case 6:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"email-ok","last_event":"` + strings.Repeat("a", 256<<10) + `"}`))
		case 7:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"truncated`))
		case 8:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"   "}`))
		case 9:
			w.WriteHeader(http.StatusNoContent)
		case 10:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":" email-1 "}`))
		case 11:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("{\"id\":\"email\\n1\"}"))
		default:
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(`{"id":"email-ok","last_event":"delivered"}`))
				return
			}
			_, _ = w.Write([]byte(`{"id":"email-ok"}`))
		}
	}))
	t.Cleanup(func() {
		close(stopStall)
		srv.Close()
	})

	combinedCA := filepath.Join(t.TempDir(), "both_cas.crt")
	pemBundle := append(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: targetSrv.Certificate().Raw})...,
	)
	if err := os.WriteFile(combinedCA, pemBundle, 0o600); err != nil {
		t.Fatal(err)
	}
	client := newTestResendClient(t, srv.URL, combinedCA, secretCanary, 150)
	req := sampleProviderRequest("k-fault-matrix")

	assertNoLeak := func(t *testing.T, err error) {
		t.Helper()
		if err == nil {
			return
		}
		if strings.Contains(err.Error(), secretCanary) ||
			strings.Contains(err.Error(), locationCanary) ||
			strings.Contains(err.Error(), "guest@example.test") {
			t.Fatalf("error leaked sensitive value: %q", err.Error())
		}
	}

	for _, redirectMode := range []struct {
		name string
		code int32
	}{
		{name: "302_second_server", code: 1},
		{name: "307_second_server", code: 2},
		{name: "307_same_origin", code: 3},
	} {
		t.Run(redirectMode.name, func(t *testing.T) {
			mode.Store(redirectMode.code)
			_, err := sendReq(t, client, req)
			se, ok := errors.AsType[*mailworker.SendError](err)
			if !ok || se.Kind != mailworker.OutcomeUnconfirmed || !errors.Is(err, mailworker.ErrUnconfirmed) {
				t.Fatalf("redirect POST = %v, want OutcomeUnconfirmed", err)
			}
			assertNoLeak(t, err)
			_, err = client.Retrieve(t.Context(), "email-ok")
			if !errors.Is(err, mailworker.ErrUnavailable) {
				t.Fatalf("redirect GET = %v, want ErrUnavailable", err)
			}
			assertNoLeak(t, err)
			if targetConns.Load() != 0 || targetHits.Load() != 0 || targetSawAuth.Load() || sameOriginStolen.Load() != 0 {
				t.Fatalf("redirect leaked request: targetConns=%d targetHits=%d targetAuth=%v sameOrigin=%d",
					targetConns.Load(), targetHits.Load(), targetSawAuth.Load(), sameOriginStolen.Load())
			}
		})
	}

	t.Run("stalled_headers_and_body_timeout", func(t *testing.T) {
		for _, stallMode := range []int32{4, 5} {
			mode.Store(stallMode)
			start := time.Now()
			_, err := sendReq(t, client, req)
			se, ok := errors.AsType[*mailworker.SendError](err)
			if !ok || se.Kind != mailworker.OutcomeUnconfirmed || time.Since(start) > time.Second {
				t.Fatalf("mode %d stalled POST = %v in %v, want OutcomeUnconfirmed", stallMode, err, time.Since(start))
			}
			start = time.Now()
			_, err = client.Retrieve(t.Context(), "email-ok")
			if !errors.Is(err, mailworker.ErrUnavailable) || time.Since(start) > time.Second {
				t.Fatalf("mode %d stalled GET = %v in %v, want ErrUnavailable", stallMode, err, time.Since(start))
			}
		}
	})

	t.Run("oversized_corrupt_blank_id_and_204", func(t *testing.T) {
		mode.Store(6)
		_, err := sendReq(t, client, req)
		se, ok := errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnconfirmed {
			t.Fatalf("oversized POST = %v, want OutcomeUnconfirmed", err)
		}
		if _, err := client.Retrieve(t.Context(), "email-ok"); !errors.Is(err, mailworker.ErrInvalidReply) {
			t.Fatalf("oversized GET = %v, want ErrInvalidReply", err)
		}

		mode.Store(7)
		_, err = sendReq(t, client, req)
		se, ok = errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeInvalidReply {
			t.Fatalf("corrupt JSON POST = %v, want OutcomeInvalidReply", err)
		}
		if _, err := client.Retrieve(t.Context(), "email-ok"); !errors.Is(err, mailworker.ErrInvalidReply) {
			t.Fatalf("corrupt JSON GET = %v, want ErrInvalidReply", err)
		}

		for _, invalidIDMode := range []int32{8, 10, 11} {
			mode.Store(invalidIDMode)
			_, err = sendReq(t, client, req)
			se, ok = errors.AsType[*mailworker.SendError](err)
			if !ok || se.Kind != mailworker.OutcomeInvalidReply {
				t.Fatalf("mode %d invalid ID POST = %v, want OutcomeInvalidReply", invalidIDMode, err)
			}
			if _, err := client.Retrieve(t.Context(), "email-ok"); !errors.Is(err, mailworker.ErrInvalidReply) {
				t.Fatalf("mode %d invalid ID GET = %v, want ErrInvalidReply", invalidIDMode, err)
			}
		}

		mode.Store(9)
		_, err = sendReq(t, client, req)
		se, ok = errors.AsType[*mailworker.SendError](err)
		if !ok || se.Kind != mailworker.OutcomeUnconfirmed {
			t.Fatalf("204 POST = %v, want OutcomeUnconfirmed", err)
		}
	})

	mode.Store(0)
	res, err := sendReq(t, client, sampleProviderRequest("k-after-faults"))
	if err != nil || res.ProviderMessageID != "email-ok" {
		t.Fatalf("subsequent send after faults = (%+v, %v)", res, err)
	}
	status, err := client.Retrieve(t.Context(), "email-ok")
	if err != nil || status.ID != "email-ok" || status.LastEvent != "delivered" {
		t.Fatalf("subsequent retrieve after faults = (%+v, %v)", status, err)
	}
}

func TestResendReplyEvidence(t *testing.T) {
	for name, body := range map[string]string{
		"id_first_wrong":    `{"id":"other","id":"m1"}`,
		"id_last_wrong":     `{"id":"m1","id":"other"}`,
		"tags_twice":        `{"id":"m1","tags":[],"tags":[{"name":"delivery_id","value":"key"}]}`,
		"value_first_wrong": `{"id":"m1","tags":[{"name":"delivery_id","value":"other","value":"key"}]}`,
		"value_last_wrong":  `{"id":"m1","tags":[{"name":"delivery_id","value":"key","value":"other"}]}`,
		"escaped_duplicate": `{"id":"m1","\u0069d":"m1"}`,
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(body))
			}))
			t.Cleanup(srv.Close)
			client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), "test-key", 1000)
			res, err := sendReq(t, client, sampleProviderRequest("key"))
			if !errors.Is(err, mailworker.ErrInvalidReply) || res.ProviderMessageID != "" {
				t.Errorf("ambiguous POST = (%+v, %v), want no ID and ErrInvalidReply", res, err)
			}
			status, err := client.VerifyDelivery(t.Context(), "key", "m1")
			if !errors.Is(err, mailworker.ErrInvalidReply) || status.ID != "" {
				t.Errorf("ambiguous GET = (%+v, %v), want no ID and ErrInvalidReply", status, err)
			}
		})
	}

	t.Run("additional_fields_and_maximum_id", func(t *testing.T) {
		id := "m+" + strings.Repeat("x", 254)
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":"` + id + `","extra":true}`))
				return
			}
			if r.Method != http.MethodGet || r.URL.Path != "/emails/"+id {
				t.Error("unexpected verification request")
			}
			_, _ = w.Write([]byte(`{"id":"` + id + `","object":"email","tags":[{"name":"delivery_id","value":"key","extra":true}]}`))
		}))
		t.Cleanup(srv.Close)
		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), "test-key", 1000)
		res, err := sendReq(t, client, sampleProviderRequest("key"))
		if err != nil || res.ProviderMessageID != id {
			t.Fatalf("extended POST = (%+v, %v)", res, err)
		}
		status, err := client.VerifyDelivery(t.Context(), "key", res.ProviderMessageID)
		if err != nil || status.ID != id {
			t.Fatalf("extended GET = (%+v, %v)", status, err)
		}
	})
}

func TestResendRejectsUnusableMessageIDs(t *testing.T) {
	for name, id := range map[string]string{
		"dot": ".", "dotdot": "..", "slash": "a/b", "backslash": `a\b`,
		"query": "a?b", "fragment": "a#b", "space": "a b",
		"over_limit": strings.Repeat("x", 255) + "é",
	} {
		t.Run(name, func(t *testing.T) {
			var posts, gets atomic.Int32
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					posts.Add(1)
				} else {
					gets.Add(1)
				}
				_ = json.NewEncoder(w).Encode(map[string]string{"id": id})
			}))
			t.Cleanup(srv.Close)
			client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), "test-key", 1000)
			res, err := sendReq(t, client, sampleProviderRequest("key"))
			if !errors.Is(err, mailworker.ErrInvalidReply) || res.ProviderMessageID != "" || posts.Load() != 1 {
				t.Errorf("POST = (%+v, %v), requests=%d, want one attempt without confirmation", res, err, posts.Load())
			}
			if _, err := client.VerifyDelivery(t.Context(), "key", id); !errors.Is(err, mailworker.ErrRejected) || gets.Load() != 0 {
				t.Errorf("VerifyDelivery = %v, GETs=%d, want ErrRejected before GET", err, gets.Load())
			}
		})
	}
}

func TestResendRetrieveAbortIdentityAndInputValidation(t *testing.T) {
	const secretCanary = "resendRetrieveCanary905"

	t.Run("aborted_get_keeps_status_unknown_and_never_sends_post", func(t *testing.T) {
		var getHits, postHits atomic.Int32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodGet:
				if r.URL.Path != "/emails/email-1" {
					t.Errorf("unexpected GET path %s", r.URL.Path)
				}
				getHits.Add(1)
				panic(http.ErrAbortHandler)
			default:
				postHits.Add(1)
			}
		}))
		t.Cleanup(srv.Close)

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)

		status, err := client.Retrieve(t.Context(), "email-1")
		if getHits.Load() != 1 || postHits.Load() != 0 || status.ID != "" || !errors.Is(err, mailworker.ErrUnavailable) {
			t.Fatalf("aborted Retrieve = (%+v, %v) getHits=%d postHits=%d", status, err, getHits.Load(), postHits.Load())
		}

		verified, err := client.VerifyDelivery(t.Context(), "019ff8c0-7248-795e-8260-53bec31e66a1", "email-1")
		if getHits.Load() != 2 || postHits.Load() != 0 || verified.ID != "" || !errors.Is(err, mailworker.ErrUnavailable) {
			t.Fatalf("aborted VerifyDelivery = (%+v, %v) getHits=%d postHits=%d", verified, err, getHits.Load(), postHits.Load())
		}

		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := client.Retrieve(canceledCtx, "email-1"); !errors.Is(err, mailworker.ErrUnavailable) || getHits.Load() != 2 || postHits.Load() != 0 {
			t.Fatalf("pre-canceled Retrieve = %v getHits=%d postHits=%d", err, getHits.Load(), postHits.Load())
		}
	})

	t.Run("control_char_email_id_rejected", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			_, _ = w.Write([]byte(`{"id":"email-dup","last_event":"delivered"}`))
		}))
		t.Cleanup(srv.Close)

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)
		if _, err := client.Retrieve(t.Context(), "email\tid"); !errors.Is(err, mailworker.ErrRejected) || hits.Load() != 0 {
			t.Fatalf("control-char emailID = %v hits=%d, want ErrRejected with 0 hits", err, hits.Load())
		}
	})

	t.Run("control_char_idempotency_key_rejected", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		t.Cleanup(srv.Close)

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)
		badReq := sampleProviderRequest("bad\r\nkey")
		if _, err := client.Prepare(badReq); !errors.Is(err, mailworker.ErrRejected) {
			t.Fatalf("control-char IdempotencyKey Prepare = %v, want ErrRejected", err)
		}
	})

	t.Run("conflicting_duplicate_delivery_id_tags_rejected", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"email-dup","last_event":"delivered","tags":[{"name":"delivery_id","value":"del-1"},{"name":"delivery_id","value":"del-other"}]}`))
		}))
		t.Cleanup(srv.Close)

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)
		if _, err := client.VerifyDelivery(t.Context(), "del-1", "email-dup"); !errors.Is(err, mailworker.ErrConflict) {
			t.Fatalf("conflicting duplicate delivery_id tags = %v, want ErrConflict", err)
		}
	})
}

func TestResendCloseIdleConnectionsGracefulAndInFlight(t *testing.T) {
	var nilClient *resend.Client
	nilClient.CloseIdleConnections()
	(&resend.Client{}).CloseIdleConnections()

	const secretCanary = "resendCloseIdleCanary906"

	t.Run("graceful_stop_closes_idle_connections_and_client_stays_usable", func(t *testing.T) {
		idleCh := make(chan struct{}, 4)
		closedCh := make(chan struct{}, 4)

		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"email-idle-ok"}`))
		}))
		srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
			switch state {
			case http.StateIdle:
				select {
				case idleCh <- struct{}{}:
				default:
				}
			case http.StateClosed:
				select {
				case closedCh <- struct{}{}:
				default:
				}
			case http.StateNew, http.StateActive, http.StateHijacked:
			}
		}
		srv.StartTLS()
		t.Cleanup(srv.Close)

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)

		res, err := sendReq(t, client, sampleProviderRequest("k-idle-1"))
		if err != nil || res.ProviderMessageID != "email-idle-ok" {
			t.Fatalf("initial send = (%+v, %v)", res, err)
		}
		select {
		case <-idleCh:
		case <-time.After(2 * time.Second):
			t.Fatal("connection did not enter idle state")
		}

		client.CloseIdleConnections()
		select {
		case <-closedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("CloseIdleConnections did not close idle connection")
		}

		res, err = sendReq(t, client, sampleProviderRequest("k-idle-2"))
		if err != nil || res.ProviderMessageID != "email-idle-ok" {
			t.Fatalf("send after CloseIdleConnections = (%+v, %v)", res, err)
		}
	})

	t.Run("close_idle_does_not_interrupt_in_flight_send", func(t *testing.T) {
		inFlight := make(chan struct{})
		release := make(chan struct{})
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.ReadAll(r.Body)
			close(inFlight)
			<-release
			_, _ = w.Write([]byte(`{"id":"email-inflight-ok"}`))
		}))
		t.Cleanup(srv.Close)

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 2000)

		type sendOutcome struct {
			res mailworker.SendResult
			err error
		}
		done := make(chan sendOutcome, 1)
		go func() {
			out, err := client.Prepare(sampleProviderRequest("k-inflight"))
			if err != nil {
				done <- sendOutcome{err: err}
				return
			}
			res, err := out.Send(t.Context())
			done <- sendOutcome{res: res, err: err}
		}()

		<-inFlight
		client.CloseIdleConnections()
		close(release)

		got := <-done
		if got.err != nil || got.res.ProviderMessageID != "email-inflight-ok" {
			t.Fatalf("in-flight send interrupted by CloseIdleConnections: (%+v, %v)", got.res, got.err)
		}
	})
}
