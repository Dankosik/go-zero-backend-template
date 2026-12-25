package providerhttp_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/providerhttp"
)

func writeServerCA(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.crt")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(path, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func writeUnrelatedCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "unrelated-providerhttp-ca"},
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

func newLocalTLSServer(t *testing.T, enableHTTP2 bool, h http.Handler) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(h)
	srv.EnableHTTP2 = enableHTTP2
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func doGet(t *testing.T, ctx context.Context, cl *http.Client, rawURL string, maxBytes int64) (int, []byte, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := cl.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, readErr := providerhttp.ReadLimit(resp.Body, maxBytes)
	return resp.StatusCode, raw, readErr
}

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

type errReader struct {
	err error
}

func (e errReader) Read([]byte) (int, error) {
	return 0, e.err
}

func TestParseHTTPSBaseURLAndNewClientValidation(t *testing.T) {
	t.Parallel()
	for name, raw := range map[string]string{
		"empty":             "",
		"http_scheme":       "http://api.example.test",
		"userinfo":          "https://user:pass@api.example.test",
		"missing_host":      "https://:443",
		"trailing_colon":    "https://api.example.test:",
		"port_zero":         "https://api.example.test:0",
		"port_leading_zero": "https://api.example.test:0443",
		"port_overflow":     "https://api.example.test:99999",
		"query":             "https://api.example.test/?a=1",
		"fragment":          "https://api.example.test/#frag",
		"nbsp":              "https://api.example.test\u00a0/pay",
		"c1_control":        "https://api.example.test/\u009b",
		"invalid_utf8":      "https://api.example.test/\xff",
	} {
		t.Run("reject_url_"+name, func(t *testing.T) {
			t.Parallel()
			if got, err := providerhttp.ParseHTTPSBaseURL(raw); !errors.Is(err, providerhttp.ErrConfig) || got != "" {
				t.Fatalf("ParseHTTPSBaseURL(%q) = (%q, %v), want ErrConfig", raw, got, err)
			}
		})
	}

	for name, tc := range map[string]struct {
		in   string
		want string
	}{
		"uppercase_host_and_slash": {in: "HTTPS://API.EXAMPLE.TEST:8443/v1///", want: "https://api.example.test:8443/v1"},
		"ipv6_port":                {in: "https://[::1]:8443/pay/", want: "https://[::1]:8443/pay"},
		"default_path":             {in: "https://api.example.test/", want: "https://api.example.test"},
	} {
		t.Run("accept_url_"+name, func(t *testing.T) {
			t.Parallel()
			got, err := providerhttp.ParseHTTPSBaseURL(tc.in)
			if err != nil || got != tc.want {
				t.Fatalf("ParseHTTPSBaseURL(%q) = (%q, %v), want %q", tc.in, got, err, tc.want)
			}
		})
	}

	badCA := filepath.Join(t.TempDir(), "bad.crt")
	if err := os.WriteFile(badCA, []byte("not pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, cfg := range map[string]providerhttp.ClientConfig{
		"zero_timeout":     {},
		"negative_timeout": {Timeout: -time.Second},
		"missing_ca":       {Timeout: time.Second, CAFile: filepath.Join(t.TempDir(), "missing.crt")},
		"invalid_pem_ca":   {Timeout: time.Second, CAFile: badCA},
	} {
		t.Run("reject_cfg_"+name, func(t *testing.T) {
			t.Parallel()
			if cl, err := providerhttp.NewClient(cfg); cl != nil || !errors.Is(err, providerhttp.ErrConfig) {
				t.Fatalf("NewClient(%+v) = (%v, %v), want ErrConfig", cfg, cl, err)
			}
		})
	}
}

func TestDoNonEmptySinglePostAcrossProtocols(t *testing.T) {
	t.Parallel()
	body := []byte(`{"event":"confirm"}`)

	for _, tc := range []struct {
		name      string
		http2     bool
		wantProto int
	}{
		{name: "reused_http1", http2: false, wantProto: 1},
		{name: "reused_http2", http2: true, wantProto: 2},
	} {
		t.Run("do_non_empty_"+tc.name, func(t *testing.T) {
			t.Parallel()
			var postHits atomic.Int32
			var dropNext atomic.Bool
			dropNext.Store(true)
			var mu sync.Mutex
			var addrs []string

			srv := newLocalTLSServer(t, tc.http2, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.ProtoMajor != tc.wantProto {
					t.Errorf("ProtoMajor = %d, want %d", r.ProtoMajor, tc.wantProto)
				}
				mu.Lock()
				addrs = append(addrs, r.RemoteAddr)
				mu.Unlock()
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(`warm`))
					return
				}
				_, _ = io.ReadAll(r.Body)
				postHits.Add(1)
				if dropNext.CompareAndSwap(true, false) {
					if !tc.http2 {
						hj, ok := w.(http.Hijacker)
						if !ok {
							t.Error("hijack unsupported")
							return
						}
						conn, _, err := hj.Hijack()
						if err == nil {
							_ = conn.Close()
						}
						return
					}
					panic(http.ErrAbortHandler)
				}
				_, _ = w.Write([]byte(`{"ok":true}`))
			}))

			cl, err := providerhttp.NewClient(providerhttp.ClientConfig{
				CAFile:  writeServerCA(t, srv),
				Timeout: time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer cl.CloseIdleConnections()

			if _, _, err := doGet(t, t.Context(), cl, srv.URL+"/warm", 64); err != nil {
				t.Fatal(err)
			}

			var reused atomic.Bool
			traceCtx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
				GotConn: func(info httptrace.GotConnInfo) {
					if info.Reused {
						reused.Store(true)
					}
				},
			})
			postReq, err := http.NewRequestWithContext(traceCtx, http.MethodPost, srv.URL+"/send", http.NoBody)
			if err != nil {
				t.Fatal(err)
			}
			postReq.Header.Set("Idempotency-Key", "idem-"+tc.name)
			if resp, err := providerhttp.DoNonEmpty(cl, postReq, body, 64); resp.StatusCode != 0 || !errors.Is(err, providerhttp.ErrUnconfirmed) {
				t.Fatalf("DoNonEmpty drop = (%+v, %v), want ErrUnconfirmed", resp, err)
			}
			if !reused.Load() {
				t.Fatal("reused = false, want true")
			}
			if postHits.Load() != 1 {
				t.Fatalf("postHits = %d, want 1", postHits.Load())
			}
			mu.Lock()
			sameAddr := len(addrs) == 2 && addrs[0] == addrs[1]
			mu.Unlock()
			if !sameAddr {
				t.Fatalf("expected reused socket, got addrs %v", addrs)
			}

			nextReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/send", http.NoBody)
			if err != nil {
				t.Fatal(err)
			}
			nextResp, err := providerhttp.DoNonEmpty(cl, nextReq, body, 64)
			if err != nil || nextResp.StatusCode != http.StatusOK || string(nextResp.Body) != `{"ok":true}` || postHits.Load() != 2 {
				t.Fatalf("subsequent reply = (%+v, %v) postHits=%d", nextResp, err, postHits.Load())
			}
		})
	}
}

func TestPreSendVsUnconfirmedNetworkMatrix(t *testing.T) {
	t.Parallel()
	body := []byte(`{"id":"1"}`)

	postTo := func(t *testing.T, ctx context.Context, cl *http.Client, rawURL string) (providerhttp.Response, error) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, rawURL, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		return providerhttp.DoNonEmpty(cl, req, body, 1024)
	}

	t.Run("dial_refused_and_tls_failures_and_cancel_during_tls", func(t *testing.T) {
		t.Parallel()
		closedSrv := newLocalTLSServer(t, false, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		closedCA := writeServerCA(t, closedSrv)
		closedURL := closedSrv.URL
		closedSrv.Close()
		closedCl, err := providerhttp.NewClient(providerhttp.ClientConfig{CAFile: closedCA, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		defer closedCl.CloseIdleConnections()
		if _, err := postTo(t, t.Context(), closedCl, closedURL+"/send"); !errors.Is(err, providerhttp.ErrPreSend) {
			t.Fatalf("dial refused = %v, want ErrPreSend", err)
		}

		var wrongCAHits atomic.Int32
		tlsSrv := newLocalTLSServer(t, false, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			wrongCAHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		wrongCACl, err := providerhttp.NewClient(providerhttp.ClientConfig{CAFile: writeUnrelatedCA(t), Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		defer wrongCACl.CloseIdleConnections()
		if _, err := postTo(t, t.Context(), wrongCACl, tlsSrv.URL+"/send"); !errors.Is(err, providerhttp.ErrPreSend) || wrongCAHits.Load() != 0 {
			t.Fatalf("wrong CA = %v hits=%d, want ErrPreSend with 0 hits", err, wrongCAHits.Load())
		}

		sysCl, err := providerhttp.NewClient(providerhttp.ClientConfig{Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		defer sysCl.CloseIdleConnections()
		if _, err := postTo(t, t.Context(), sysCl, tlsSrv.URL+"/send"); !errors.Is(err, providerhttp.ErrPreSend) || wrongCAHits.Load() != 0 {
			t.Fatalf("system roots on self-signed = %v hits=%d, want ErrPreSend with 0 hits", err, wrongCAHits.Load())
		}

		var tls11Hits atomic.Int32
		tls11Srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			tls11Hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		tls11Srv.TLS = &tls.Config{MinVersion: tls.VersionTLS10, MaxVersion: tls.VersionTLS11}
		tls11Srv.StartTLS()
		t.Cleanup(tls11Srv.Close)
		tls11Cl, err := providerhttp.NewClient(providerhttp.ClientConfig{CAFile: writeServerCA(t, tls11Srv), Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		defer tls11Cl.CloseIdleConnections()
		if _, err := postTo(t, t.Context(), tls11Cl, tls11Srv.URL+"/send"); !errors.Is(err, providerhttp.ErrPreSend) || tls11Hits.Load() != 0 {
			t.Fatalf("TLS 1.1 = %v hits=%d, want ErrPreSend with 0 hits", err, tls11Hits.Load())
		}

		var plainHits atomic.Int32
		plainSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			plainHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(plainSrv.Close)
		plainHTTPSURL := "https://" + strings.TrimPrefix(plainSrv.URL, "http://") + "/send"
		if _, err := postTo(t, t.Context(), wrongCACl, plainHTTPSURL); !errors.Is(err, providerhttp.ErrPreSend) || plainHits.Load() != 0 {
			t.Fatalf("plain HTTP on HTTPS URL = %v hits=%d, want ErrPreSend with 0 hits", err, plainHits.Load())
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
		if _, err := postTo(t, t.Context(), wrongCACl, "https://"+garbageLn.Addr().String()+"/send"); !errors.Is(err, providerhttp.ErrPreSend) {
			t.Fatalf("garbage banner = %v, want ErrPreSend", err)
		}

		abortLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = abortLn.Close() })
		go func() {
			for {
				conn, acceptErr := abortLn.Accept()
				if acceptErr != nil {
					return
				}
				_ = conn.Close()
			}
		}()
		if _, err := postTo(t, t.Context(), wrongCACl, "https://"+abortLn.Addr().String()+"/send"); !errors.Is(err, providerhttp.ErrPreSend) {
			t.Fatalf("TLS handshake TCP abort = %v, want ErrPreSend", err)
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
		stallCl, err := providerhttp.NewClient(providerhttp.ClientConfig{Timeout: 2 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		defer stallCl.CloseIdleConnections()
		if _, err := postTo(t, t.Context(), stallCl, "https://"+stallLn.Addr().String()+"/send"); !errors.Is(err, providerhttp.ErrPreSend) {
			t.Fatalf("TLSHandshakeTimeout = %v, want ErrPreSend", err)
		}

		for i := range 10 {
			cancelCtx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
			_, err := postTo(t, cancelCtx, stallCl, "https://"+stallLn.Addr().String()+"/send")
			cancel()
			if !errors.Is(err, providerhttp.ErrUnconfirmed) {
				t.Fatalf("iteration %d cancel during TLS handshake = %v, want deterministic ErrUnconfirmed", i, err)
			}
		}
	})

	t.Run("stale_idle_http1_and_h2_dead_conn_fallback_and_post_tls_close_stay_unconfirmed", func(t *testing.T) {
		t.Parallel()
		var armDrop atomic.Bool
		var postHits atomic.Int32
		staleSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(`ok`))
				return
			}
			postHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		staleSrv.Listener = &dropOnNextReadListener{Listener: staleSrv.Listener, armDrop: &armDrop}
		staleSrv.StartTLS()
		t.Cleanup(staleSrv.Close)

		staleCl, err := providerhttp.NewClient(providerhttp.ClientConfig{CAFile: writeServerCA(t, staleSrv), Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		defer staleCl.CloseIdleConnections()
		if _, _, err := doGet(t, t.Context(), staleCl, staleSrv.URL+"/warm", 64); err != nil {
			t.Fatal(err)
		}
		armDrop.Store(true)
		if _, err := postTo(t, t.Context(), staleCl, staleSrv.URL+"/send"); !errors.Is(err, providerhttp.ErrUnconfirmed) || postHits.Load() != 0 {
			t.Fatalf("stale idle HTTP/1 = %v hits=%d, want ErrUnconfirmed with 0 hits", err, postHits.Load())
		}

		h2Srv := newLocalTLSServer(t, true, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`ok`))
		}))
		h2Cl, err := providerhttp.NewClient(providerhttp.ClientConfig{CAFile: writeServerCA(t, h2Srv), Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		defer h2Cl.CloseIdleConnections()
		if _, _, err := doGet(t, t.Context(), h2Cl, h2Srv.URL+"/warm", 64); err != nil {
			t.Fatal(err)
		}
		h2Srv.Close()
		if _, err := postTo(t, t.Context(), h2Cl, h2Srv.URL+"/send"); !errors.Is(err, providerhttp.ErrUnconfirmed) {
			t.Fatalf("dead H2 reused conn fallback dial = %v, want ErrUnconfirmed", err)
		}

		certSrv := newLocalTLSServer(t, false, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		tlsLn := tls.NewListener(ln, &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{certSrv.TLS.Certificates[0]},
		})
		var acceptWG sync.WaitGroup
		acceptWG.Go(func() {
			for {
				conn, acceptErr := tlsLn.Accept()
				if acceptErr != nil {
					return
				}
				if tc, ok := conn.(*tls.Conn); ok {
					hsCtx, cancelHS := context.WithTimeout(t.Context(), time.Second)
					_ = tc.HandshakeContext(hsCtx)
					cancelHS()
				}
				_ = conn.Close()
			}
		})
		t.Cleanup(func() {
			_ = ln.Close()
			acceptWG.Wait()
		})
		postTLSCl, err := providerhttp.NewClient(providerhttp.ClientConfig{CAFile: writeServerCA(t, certSrv), Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		defer postTLSCl.CloseIdleConnections()
		if _, err := postTo(t, t.Context(), postTLSCl, "https://"+ln.Addr().String()+"/send"); !errors.Is(err, providerhttp.ErrUnconfirmed) {
			t.Fatalf("post-TLS immediate close = %v, want ErrUnconfirmed", err)
		}
	})

	t.Run("invalid_inputs_and_precancel_and_tls12_tls13", func(t *testing.T) {
		t.Parallel()
		var hits atomic.Int32
		srv := newLocalTLSServer(t, false, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			_, _ = w.Write([]byte(`ok`))
		}))
		cl, err := providerhttp.NewClient(providerhttp.ClientConfig{CAFile: writeServerCA(t, srv), Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		defer cl.CloseIdleConnections()

		validReq, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/send", http.NoBody)
		getReq, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/send", http.NoBody)
		headReq, _ := http.NewRequestWithContext(t.Context(), http.MethodHead, srv.URL+"/send", http.NoBody)
		httpReq, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://127.0.0.1/send", http.NoBody)
		userReq, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://u:p@127.0.0.1/send", http.NoBody)
		withBodyReq, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/send", strings.NewReader("extra"))

		for _, tc := range []struct {
			name string
			cl   *http.Client
			req  *http.Request
			body []byte
			max  int64
		}{
			{"nil_client", nil, validReq, body, 64},
			{"nil_req", cl, nil, body, 64},
			{"empty_body", cl, validReq, nil, 64},
			{"zero_max", cl, validReq, body, 0},
			{"negative_max", cl, validReq, body, -1},
			{"max_int64_limit", cl, validReq, body, math.MaxInt64},
			{"get_method", cl, getReq, body, 64},
			{"head_method", cl, headReq, body, 64},
			{"empty_method", cl, &http.Request{URL: &url.URL{Scheme: "https", Host: "api.example.test"}}, body, 64},
			{"nil_url", cl, &http.Request{Method: http.MethodPost}, body, 64},
			{"http_scheme", cl, httpReq, body, 64},
			{"upper_scheme", cl, &http.Request{Method: http.MethodPost, URL: &url.URL{Scheme: "HTTPS", Host: "api.example.test"}}, body, 64},
			{"empty_hostname", cl, &http.Request{Method: http.MethodPost, URL: &url.URL{Scheme: "https", Host: ":443"}}, body, 64},
			{"userinfo_url", cl, userReq, body, 64},
			{"existing_body", cl, withBodyReq, body, 64},
		} {
			if resp, err := providerhttp.DoNonEmpty(tc.cl, tc.req, tc.body, tc.max); resp.StatusCode != 0 || !errors.Is(err, providerhttp.ErrInvalidRequest) {
				t.Fatalf("%s = (%+v, %v), want ErrInvalidRequest", tc.name, resp, err)
			}
		}

		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := postTo(t, canceledCtx, cl, srv.URL+"/send"); !errors.Is(err, providerhttp.ErrPreSend) {
			t.Fatalf("pre-canceled = %v, want ErrPreSend", err)
		}
		if hits.Load() != 0 {
			t.Fatalf("invalid/pre-canceled requests reached server %d times, want 0", hits.Load())
		}

		for _, ver := range []struct {
			name string
			v    uint16
		}{
			{name: "tls12", v: tls.VersionTLS12},
			{name: "tls13", v: tls.VersionTLS13},
		} {
			t.Run(ver.name, func(t *testing.T) {
				t.Parallel()
				s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.TLS == nil || r.TLS.Version != ver.v {
						t.Errorf("negotiated TLS %x, want %x", r.TLS.Version, ver.v)
					}
					_, _ = w.Write([]byte(`ok`))
				}))
				s.TLS = &tls.Config{MinVersion: ver.v, MaxVersion: ver.v}
				s.StartTLS()
				t.Cleanup(s.Close)

				verCl, err := providerhttp.NewClient(providerhttp.ClientConfig{CAFile: writeServerCA(t, s), Timeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				defer verCl.CloseIdleConnections()
				resp, err := postTo(t, t.Context(), verCl, s.URL+"/send")
				if err != nil || string(resp.Body) != "ok" {
					t.Fatalf("%s reply = (%+v, %v)", ver.name, resp, err)
				}
			})
		}
	})
}

func TestProxyIsolationRedirectsAndReadLimit(t *testing.T) {
	t.Run("ignores_proxy_env_using_local_servers", func(t *testing.T) {
		if os.Getenv("TEST_PROVIDERHTTP_PROXY") != "1" {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
			cmd.Env = append(os.Environ(), "TEST_PROVIDERHTTP_PROXY=1")
			if output, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("proxy test in fresh process: %v\n%s", err, output)
			}
			return
		}

		const host = "provider.example.com"
		var proxyHits, originHits atomic.Int32
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodConnect || r.Host != host+":443" {
				t.Errorf("unexpected proxy request: %s %s", r.Method, r.Host)
			}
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

		originSrv := newLocalTLSServer(t, false, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.Host != host || r.URL.Path != "/send" {
				t.Errorf("unexpected origin request: %s %s%s", r.Method, r.Host, r.URL.Path)
			}
			originHits.Add(1)
			_, _ = w.Write([]byte(`direct`))
		}))
		cl, err := providerhttp.NewClient(providerhttp.ClientConfig{CAFile: writeServerCA(t, originSrv), Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		defer cl.CloseIdleConnections()

		tr, ok := cl.Transport.(*http.Transport)
		if !ok {
			t.Fatalf("transport type = %T, want *http.Transport", cl.Transport)
		}
		dial := tr.DialContext
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			switch addr {
			case host + ":443":
				return dial(ctx, network, originSrv.Listener.Addr().String())
			case proxySrv.Listener.Addr().String():
				return dial(ctx, network, addr)
			default:
				return nil, errors.New("unexpected dial address: " + addr)
			}
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://"+host+"/send", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		controlTransport := tr.Clone()
		controlTransport.Proxy = http.ProxyFromEnvironment
		control := &http.Client{Transport: controlTransport, Timeout: cl.Timeout}
		defer control.CloseIdleConnections()
		if _, err := providerhttp.DoNonEmpty(control, req, []byte(`{"x":1}`), 64); err == nil || proxyHits.Load() != 1 || originHits.Load() != 0 {
			t.Fatalf("control: err=%v proxyHits=%d originHits=%d", err, proxyHits.Load(), originHits.Load())
		}
		resp, err := providerhttp.DoNonEmpty(cl, req, []byte(`{"x":1}`), 64)
		if err != nil || string(resp.Body) != "direct" || proxyHits.Load() != 1 || originHits.Load() != 1 {
			t.Fatalf("proxy test = (%+v, %v) proxyHits=%d originHits=%d", resp, err, proxyHits.Load(), originHits.Load())
		}
	})

	t.Run("redirects_not_followed_and_read_bounds_preserve_status_and_keepalive", func(t *testing.T) {
		var targetHits atomic.Int32
		targetSrv := newLocalTLSServer(t, false, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			targetHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		var mode atomic.Int32
		originSrv := newLocalTLSServer(t, false, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.ReadAll(r.Body)
			switch mode.Load() {
			case 1:
				w.Header().Set("Location", targetSrv.URL+"/trap")
				w.WriteHeader(http.StatusTemporaryRedirect)
				_, _ = w.Write([]byte(`redirect`))
			case 2:
				_, _ = w.Write([]byte(strings.Repeat("a", 64)))
			case 3:
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(strings.Repeat("b", 65)))
			case 4:
				w.Header().Set("Content-Length", "32")
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte("short"))
			default:
				_, _ = w.Write([]byte("ok"))
			}
		}))
		cl, err := providerhttp.NewClient(providerhttp.ClientConfig{CAFile: writeServerCA(t, originSrv), Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		defer cl.CloseIdleConnections()

		mode.Store(1)
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, originSrv.URL+"/send", http.NoBody)
		req.Header.Set("Authorization", "Bearer secret")
		resp, err := providerhttp.DoNonEmpty(cl, req, []byte(`{"x":1}`), 64)
		if err != nil || resp.StatusCode != http.StatusTemporaryRedirect || string(resp.Body) != "redirect" || targetHits.Load() != 0 {
			t.Fatalf("redirect = (%+v, %v) targetHits=%d", resp, err, targetHits.Load())
		}

		mode.Store(2)
		var reused atomic.Bool
		traceCtx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				if info.Reused {
					reused.Store(true)
				}
			},
		})
		status2, raw2, err := doGet(t, traceCtx, cl, originSrv.URL+"/exact", 64)
		if err != nil || status2 != http.StatusOK || len(raw2) != 64 || !reused.Load() {
			t.Fatalf("exact 64B GET = (status=%d len=%d err=%v reused=%v)", status2, len(raw2), err, reused.Load())
		}

		mode.Store(3)
		overReq, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, originSrv.URL+"/over", http.NoBody)
		overResp, err := providerhttp.DoNonEmpty(cl, overReq, []byte(`{"x":1}`), 64)
		if !errors.Is(err, providerhttp.ErrResponseTooLarge) || overResp.StatusCode != http.StatusConflict {
			t.Fatalf("oversized 409 POST = (%+v, %v), want StatusConflict + ErrResponseTooLarge", overResp, err)
		}

		mode.Store(4)
		truncReq, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, originSrv.URL+"/trunc", http.NoBody)
		truncResp, err := providerhttp.DoNonEmpty(cl, truncReq, []byte(`{"x":1}`), 64)
		if !errors.Is(err, providerhttp.ErrReadFailed) || truncResp.StatusCode != http.StatusConflict {
			t.Fatalf("truncated 409 POST = (%+v, %v), want StatusConflict + ErrReadFailed", truncResp, err)
		}

		mode.Store(0)
		if status5, raw5, err := doGet(t, t.Context(), cl, originSrv.URL+"/ok", 64); err != nil || status5 != http.StatusOK || string(raw5) != "ok" {
			t.Fatalf("recovery GET = (%d, %q, %v)", status5, raw5, err)
		}

		for _, tc := range []struct {
			name string
			r    io.Reader
			max  int64
			want error
		}{
			{"nil_reader", nil, 64, providerhttp.ErrReadFailed},
			{"zero_max", strings.NewReader("abc"), 0, providerhttp.ErrInvalidRequest},
			{"negative_max", strings.NewReader("abc"), -1, providerhttp.ErrInvalidRequest},
			{"max_int64", strings.NewReader("abc"), math.MaxInt64, providerhttp.ErrInvalidRequest},
			{"err_reader", errReader{err: errors.New("boom")}, 64, providerhttp.ErrReadFailed},
		} {
			if _, err := providerhttp.ReadLimit(tc.r, tc.max); !errors.Is(err, tc.want) {
				t.Fatalf("ReadLimit(%s) = %v, want %v", tc.name, err, tc.want)
			}
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDoNonEmptySyntheticDispatchAndNoAliasing(t *testing.T) {
	t.Parallel()
	dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}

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
		if _, err := providerhttp.DoNonEmpty(cl, req, payload, 64); !errors.Is(err, want) {
			t.Fatalf("DoNonEmpty returned %v, want %v", err, want)
		}
	}

	t.Run("no_getconn_and_post_connect_hooks_fail_closed", func(t *testing.T) {
		check(t, nil, dialErr, providerhttp.ErrUnconfirmed)
		for name, hook := range map[string]func(*httptrace.ClientTrace, io.Reader){
			"got_conn":            func(tr *httptrace.ClientTrace, _ io.Reader) { tr.GotConn(httptrace.GotConnInfo{}) },
			"wrote_header_field":  func(tr *httptrace.ClientTrace, _ io.Reader) { tr.WroteHeaderField("X", []string{"1"}) },
			"wrote_headers":       func(tr *httptrace.ClientTrace, _ io.Reader) { tr.WroteHeaders() },
			"wrote_request":       func(tr *httptrace.ClientTrace, _ io.Reader) { tr.WroteRequest(httptrace.WroteRequestInfo{}) },
			"first_response_byte": func(tr *httptrace.ClientTrace, _ io.Reader) { tr.GotFirstResponseByte() },
			"body_read":           func(_ *httptrace.ClientTrace, body io.Reader) { var b [1]byte; _, _ = body.Read(b[:]) },
			"tls_ok_then_err": func(tr *httptrace.ClientTrace, _ io.Reader) {
				tr.TLSHandshakeDone(tls.ConnectionState{}, nil)
				tr.TLSHandshakeDone(tls.ConnectionState{}, x509.UnknownAuthorityError{})
			},
			"multi_getconn": func(tr *httptrace.ClientTrace, _ io.Reader) { tr.GetConn("api.example.test:443") },
		} {
			t.Run(name, func(t *testing.T) {
				check(t, func(tr *httptrace.ClientTrace, body io.Reader) {
					tr.GetConn("api.example.test:443")
					hook(tr, body)
				}, dialErr, providerhttp.ErrUnconfirmed)
			})
		}
	})

	for _, tc := range []struct {
		name         string
		handshakeErr error
		returned     error
		want         error
	}{
		{"dns", nil, &net.DNSError{Err: "no such host", Name: "api.example.test"}, providerhttp.ErrPreSend},
		{"read_op", nil, &net.OpError{Op: "read", Net: "tcp", Err: errors.New("reset")}, providerhttp.ErrUnconfirmed},
		{"tls_alert_no_hook", nil, tls.AlertError(70), providerhttp.ErrUnconfirmed},
		{"tls_mismatched_err", io.EOF, errors.New("other"), providerhttp.ErrUnconfirmed},
		{"tls_canceled", context.Canceled, context.Canceled, providerhttp.ErrUnconfirmed},
		{"tls_deadline", context.DeadlineExceeded, context.DeadlineExceeded, providerhttp.ErrUnconfirmed},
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

	t.Run("clones_request_and_body_without_aliasing", func(t *testing.T) {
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

		if _, err := providerhttp.DoNonEmpty(cl, req, body, 64); !errors.Is(err, providerhttp.ErrUnconfirmed) {
			t.Fatalf("DoNonEmpty = %v, want ErrUnconfirmed", err)
		}
		req.Header.Set("X-Caller", "after")
		body[0] = 'X'
		close(returned)

		if got := <-readDone; got != `{"id":"original"}|before` {
			t.Fatalf("in-flight reader observed caller mutation: %q", got)
		}
		if req.Header.Get("Cookie") != "" {
			t.Fatalf("caller request Header was mutated by transport: Cookie=%q", req.Header.Get("Cookie"))
		}
	})
}
