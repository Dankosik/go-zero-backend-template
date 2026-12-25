package delegation_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MicahParks/jwkset"
	"github.com/golang-jwt/jwt/v5"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/safelog"
)

func TestNewServerAndExchangerValidation(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	trust, err := identity.NewTrust(identity.Config{
		Issuer: srv.URL + "/realms/test", Roots: roots,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second, MaxBytes: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer trust.Close()

	if _, ok := delegation.Caller(t.Context()); ok {
		t.Fatal("empty context reported verified caller")
	}
	var zeroServer delegation.Server
	if zeroServer.AllowedPeers() != nil {
		t.Fatal("zero server returned peers")
	}
	if _, err := zeroServer.UnaryServerInterceptor()(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/svc/Op"}, func(context.Context, any) (any, error) {
		return nil, nil
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("zero server interceptor = %v, want PermissionDenied", err)
	}

	var zeroEx delegation.Exchanger
	if _, err := zeroEx.Exchange(t.Context(), "invitations", "invitations.get"); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("zero exchanger = %v, want ErrUnavailable", err)
	}

	for name, cfg := range map[string]delegation.ServerConfig{
		"empty_peers":   {},
		"wildcard_peer": {Peers: map[string]delegation.PeerPolicy{"*.test": {Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.ServiceOnly}}}},
		"empty_methods": {Peers: map[string]delegation.PeerPolicy{"portal.test": {}}},
		"bad_method":    {Peers: map[string]delegation.PeerPolicy{"portal.test": {Methods: map[string]delegation.Grant{"relative": delegation.ServiceOnly}}}},
		"bad_grant":     {Peers: map[string]delegation.PeerPolicy{"portal.test": {Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.Grant(99)}}}},
		"missing_aud":   {Peers: map[string]delegation.PeerPolicy{"portal.test": {ClientID: "portal-api", Methods: map[string]delegation.Grant{"/svc/Write": delegation.RequiresUser}}}},
		"missing_cid":   {Audience: "invitations-rpc", Peers: map[string]delegation.PeerPolicy{"portal.test": {Methods: map[string]delegation.Grant{"/svc/Write": delegation.RequiresUser}}}},
		"dup_client_id": {Audience: "invitations-rpc", Peers: map[string]delegation.PeerPolicy{
			"a.test": {ClientID: "shared", Methods: map[string]delegation.Grant{"/svc/Write": delegation.RequiresUser}},
			"b.test": {ClientID: "shared", Methods: map[string]delegation.Grant{"/svc/Write": delegation.RequiresUser}},
		}},
		"svc_only_cid": {Peers: map[string]delegation.PeerPolicy{
			"probe.test": {ClientID: "stray", Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.ServiceOnly}},
		}},
	} {
		t.Run("server/"+name, func(t *testing.T) {
			if _, err := delegation.NewServer(trust, cfg); err == nil {
				t.Fatalf("accepted invalid ServerConfig %s", name)
			}
		})
	}
	if _, err := delegation.NewServer(nil, delegation.ServerConfig{
		Audience: "invitations-rpc",
		Peers:    map[string]delegation.PeerPolicy{"portal.test": {ClientID: "portal-api", Methods: map[string]delegation.Grant{"/svc/Write": delegation.RequiresUser}}},
	}); err == nil {
		t.Fatal("accepted RequiresUser without trust source")
	}

	serviceOnly, err := delegation.NewServer(nil, delegation.ServerConfig{
		Peers: map[string]delegation.PeerPolicy{
			"probe.test": {Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.ServiceOnly}},
		},
	})
	if err != nil {
		t.Fatalf("ServiceOnly without trust failed: %v", err)
	}
	peers := serviceOnly.AllowedPeers()
	peers[0] = "mutated.test"
	if got := serviceOnly.AllowedPeers(); len(got) != 1 || got[0] != "probe.test" {
		t.Fatalf("AllowedPeers aliased internal slice: %v", got)
	}

	for name, cfg := range map[string]delegation.ExchangerConfig{
		"empty_targets":     {ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096},
		"blank_name":        {ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Targets: map[string]delegation.Target{" ": {Audience: "inv"}}},
		"empty_aud":         {ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Targets: map[string]delegation.Target{"inv": {}}},
		"bad_aud_scope":     {ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Targets: map[string]delegation.Target{"inv": {Audience: "inv", AudienceScope: "a b"}}},
		"openid_aud_scope":  {ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Targets: map[string]delegation.Target{"inv": {Audience: "inv", AudienceScope: "openid"}}},
		"offline_aud_scope": {ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Targets: map[string]delegation.Target{"inv": {Audience: "inv", AudienceScope: "offline_access"}}},
	} {
		t.Run("exchanger/"+name, func(t *testing.T) {
			if _, err := delegation.NewExchanger(trust, cfg); err == nil {
				t.Fatalf("accepted invalid ExchangerConfig %s", name)
			}
		})
	}
	ex, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096,
		Targets: map[string]delegation.Target{"inv": {Audience: "invitations-rpc"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ex.Exchange(t.Context(), "unknown", "invitations.get"); !errors.Is(err, identity.ErrExchangeDenied) {
		t.Fatalf("unknown target = %v, want ErrExchangeDenied", err)
	}
}

func writeTestPKI(t *testing.T, dir string, clients ...string) {
	t.Helper()
	now := time.Now()
	write := func(name, kind string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	caPub, caKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, caPub, caKey)
	if err != nil {
		t.Fatal(err)
	}
	write("ca.pem", "CERTIFICATE", caDER)

	all := append([]string{"server"}, clients...)
	for i, name := range all {
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		leaf := &x509.Certificate{
			SerialNumber: big.NewInt(int64(i) + 2), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
			KeyUsage: x509.KeyUsageDigitalSignature,
		}
		if name == "server" {
			leaf.DNSNames = []string{"server.test"}
			leaf.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		} else {
			leaf.DNSNames = []string{name}
			leaf.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		}
		raw, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, caKey)
		if err != nil {
			t.Fatal(err)
		}
		write(name+".pem", "CERTIFICATE", raw)
		der, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		write(name+".key", "PRIVATE KEY", der)
	}
}

func TestDelegationEndToEndOverMTLS(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	jwk, err := jwkset.NewJWKFromKey(&priv.PublicKey, jwkset.JWKOptions{
		Metadata: jwkset.JWKMetadataOptions{KID: "k1", USE: "sig", ALG: "RS256"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var issuerURL string
	sign := func(kid string, claims jwt.MapClaims) string {
		tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
		tok.Header["typ"] = "at+jwt"
		tok.Header["kid"] = kid
		raw, err := tok.SignedString(priv)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	var serverClock atomic.Int64
	serverClock.Store(time.Now().Unix())
	var certsMode atomic.Int32
	var gotExchangeScope atomic.Value
	releaseCerts := make(chan struct{})
	oidcSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/realms/test/protocol/openid-connect/certs":
			switch certsMode.Load() {
			case 1:
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			case 2:
				select {
				case <-r.Context().Done():
				case <-releaseCerts:
				}
				return
			}
			_ = json.MarshalWrite(w, jwkset.JWKSMarshal{Keys: []jwkset.JWKMarshal{jwk.Marshal()}})
		case "/realms/test/protocol/openid-connect/token":
			if err := r.ParseForm(); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			rawScope := r.PostForm.Get("scope")
			gotExchangeScope.Store(rawScope)
			grantedScopes := make([]string, 0, 2)
			for s := range strings.SplitSeq(rawScope, " ") {
				if s != "" && s != "aud-target-rpc" {
					grantedScopes = append(grantedScopes, s)
				}
			}
			nowSec := serverClock.Load()
			_ = json.MarshalWrite(w, map[string]any{
				"access_token": sign("k1", jwt.MapClaims{
					"iss": issuerURL, "aud": r.PostForm.Get("audience"),
					"client_id": "portal-api", "azp": "portal-api",
					"sub": "user-1", "sid": "sess-1", "jti": "jti-2",
					"scope": strings.Join(grantedScopes, " "), "iat": nowSec, "exp": nowSec + 30,
				}),
				"token_type":        "Bearer",
				"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(oidcSrv.Close)
	t.Cleanup(func() { close(releaseCerts) })
	issuerURL = oidcSrv.URL + "/realms/test"

	roots := x509.NewCertPool()
	roots.AddCert(oidcSrv.Certificate())
	serverTrust, err := identity.NewTrust(identity.Config{
		Issuer: issuerURL, Roots: roots,
		RefreshInterval: 5 * time.Second, MaxAge: time.Hour, Timeout: 2 * time.Second, MaxBytes: 16 << 10,
		Now: func() time.Time { return time.Unix(serverClock.Load(), 0) },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(serverTrust.Close)

	guard, err := delegation.NewServer(serverTrust, delegation.ServerConfig{
		Audience: "target-rpc",
		Peers: map[string]delegation.PeerPolicy{
			"portal.test": {
				ClientID: "portal-api",
				Methods:  map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.RequiresUser},
			},
			"other.test": {
				ClientID: "other-api",
				Methods:  map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.RequiresUser},
			},
			"probe.test": {
				Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.ServiceOnly},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	writeTestPKI(t, dir, "portal.test", "other.test", "probe.test")
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	srv, err := peer.NewTLSServer("target", local.Server{
		ListenOn: addr, TimeoutMillis: 250, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 4000,
	}, peer.TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, "server.pem"),
		KeyFile:  filepath.Join(dir, "server.key"),
	}, guard.AllowedPeers(), func(*grpc.Server) {}, peer.WithUnaryInterceptors(
		guard.UnaryServerInterceptor(),
		func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
			if id, _ := peer.Identity(ctx); id == "portal.test" {
				c, ok := delegation.Caller(ctx)
				if !ok || c.Peer != "portal.test" || c.Delegator != "portal.test" || c.ClientID != "portal-api" || c.Access.Subject != "user-1" || !c.Access.HasScope("items.write") {
					return nil, status.Error(codes.Internal, "missing verified delegation")
				}
			}
			return handle(ctx, req)
		},
	))
	if err != nil {
		t.Fatal(err)
	}
	var logMu sync.Mutex
	var logBuf bytes.Buffer
	prevWriter := logx.Reset()
	t.Cleanup(func() { logx.SetWriter(prevWriter) })
	logx.SetWriter(safelog.NewWriter(logx.NewWriter(lockedWriter{mu: &logMu, buf: &logBuf})))
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(t.Context()) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-serveDone; err != nil {
			t.Error(err)
		}
	})

	portalTrust, err := identity.NewTrust(identity.Config{
		Issuer: issuerURL, Roots: roots,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second, MaxBytes: 16 << 10,
		Now: func() time.Time { return time.Unix(serverClock.Load(), 0) },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer portalTrust.Close()

	ex, err := delegation.NewExchanger(portalTrust, delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: "portal-secret", Timeout: time.Second, MaxBytes: 8192,
		Targets: map[string]delegation.Target{"target": {Audience: "target-rpc", AudienceScope: "aud-target-rpc"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(fmt.Sprintf("%v %+v %#v", ex, ex, ex), "portal-secret") {
		t.Fatal("Exchanger leaked secret in formatting")
	}
	if !ex.HasTarget("target") || ex.HasTarget("missing") {
		t.Fatal("HasTarget did not match configured targets")
	}

	auth, err := identity.Bearer(portalTrust, identity.Profile{ClientID: "web", Audience: "portal-api"}, "items.read")
	if err != nil {
		t.Fatal(err)
	}
	nowSec := serverClock.Load()
	subjectTok := sign("k1", jwt.MapClaims{
		"iss": issuerURL, "aud": "portal-api", "client_id": "web", "azp": "web",
		"sub": "user-1", "sid": "sess-1", "jti": "jti-1",
		"scope": "items.read items.write", "iat": nowSec - 5, "exp": nowSec + 120,
	})
	authedCtxCh := make(chan context.Context, 1)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/items", nil)
	req.Header.Set("Authorization", "Bearer "+subjectTok)
	w := httptest.NewRecorder()
	auth.Middleware(func(w http.ResponseWriter, r *http.Request) {
		authedCtxCh <- r.Context()
		w.WriteHeader(http.StatusOK)
	})(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("bearer auth HTTP %d", w.Code)
	}
	creds, err := ex.Exchange(<-authedCtxCh, "target", "items.write")
	if err != nil {
		t.Fatalf("exchange failed: %v", err)
	}
	if got, _ := gotExchangeScope.Load().(string); got != "items.write aud-target-rpc" {
		t.Fatalf("exchange scope = %q, want %q", got, "items.write aud-target-rpc")
	}

	dial := func(role string) *grpc.ClientConn {
		t.Helper()
		clientCfg := rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096}
		files := peer.TLS{CAFile: filepath.Join(dir, "ca.pem"), CertFile: filepath.Join(dir, role+".pem"), KeyFile: filepath.Join(dir, role+".key")}
		conn, err := rpcclient.ConnectTLS("target", clientCfg, rpcclient.Target{Target: addr, TimeoutMillis: 3000}, files, "server.test")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}

	probeClient := health.NewHealthClient(dial("probe.test"))
	if resp, err := probeClient.Check(t.Context(), &health.HealthCheckRequest{}, grpc.WaitForReady(true)); err != nil || resp.GetStatus() != health.HealthCheckResponse_SERVING {
		t.Fatalf("ServiceOnly probe failed: %v, %v", resp, err)
	}
	if _, err := probeClient.Check(t.Context(), &health.HealthCheckRequest{}, grpc.PerRPCCredentials(creds)); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("ServiceOnly accepted delegation credentials: %v", err)
	}

	portalClient := health.NewHealthClient(dial("portal.test"))
	if resp, err := portalClient.Check(t.Context(), &health.HealthCheckRequest{}, grpc.PerRPCCredentials(creds)); err != nil || resp.GetStatus() != health.HealthCheckResponse_SERVING {
		t.Fatalf("delegated portal call failed: %v, %v", resp, err)
	}
	if _, err := portalClient.Check(t.Context(), &health.HealthCheckRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("missing user token returned %v, want PermissionDenied", err)
	}
	rawFwd := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+subjectTok))
	if _, err := portalClient.Check(rawFwd, &health.HealthCheckRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("forwarded subject token returned %v, want Unauthenticated", err)
	}

	otherClient := health.NewHealthClient(dial("other.test"))
	if _, err := otherClient.Check(t.Context(), &health.HealthCheckRequest{}, grpc.PerRPCCredentials(creds)); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("mismatched peer replaying portal credentials returned %v, want Unauthenticated", err)
	}

	unknownKeyRaw := sign("k-unknown", jwt.MapClaims{
		"iss": issuerURL, "aud": "target-rpc", "client_id": "portal-api", "azp": "portal-api",
		"sub": "user-1", "sid": "sess-1", "jti": "jti-jwks", "scope": "items.write",
		"iat": nowSec, "exp": nowSec + 30,
	})
	unknownCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+unknownKeyRaw))

	serverClock.Add(5)
	certsMode.Store(1)
	var trailer metadata.MD
	if _, err := portalClient.Check(unknownCtx, &health.HealthCheckRequest{}, grpc.Trailer(&trailer)); status.Code(err) != codes.Unavailable || !delegation.Uncommitted(trailer) {
		t.Fatalf("receiver JWKS outage returned %v trailer=%v, want Unavailable+uncommitted", err, trailer)
	}

	serverClock.Add(5)
	certsMode.Store(2)
	logMu.Lock()
	logOffset := logBuf.Len()
	logMu.Unlock()
	var timeoutTrailer metadata.MD
	if _, err := portalClient.Check(unknownCtx, &health.HealthCheckRequest{}, grpc.Trailer(&timeoutTrailer)); status.Code(err) != codes.DeadlineExceeded || !delegation.Uncommitted(timeoutTrailer) {
		t.Fatalf("receiver JWKS timeout returned %v trailer=%v, want DeadlineExceeded+uncommitted", err, timeoutTrailer)
	}
	logMu.Lock()
	timeoutLogs := logBuf.String()[logOffset:]
	logMu.Unlock()
	if !strings.Contains(timeoutLogs, `"access_reason":"source_timeout"`) || !strings.Contains(timeoutLogs, `"caller_kind":"delegated"`) {
		t.Fatalf("receiver JWKS timeout missing delegated source_timeout log: %s", timeoutLogs)
	}
	certsMode.Store(0)
}

type lockedWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func TestWriteRPCProblems(t *testing.T) {
	checkProblem := func(t *testing.T, w *httptest.ResponseRecorder, wantHTTP int, wantCode string) {
		t.Helper()
		var p struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if w.Code != wantHTTP || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Code != wantCode {
			t.Fatalf("got %d %s, want %d %s", w.Code, p.Code, wantHTTP, wantCode)
		}
		if wantHTTP == 401 && w.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatal("missing Bearer challenge")
		}
	}

	for _, tc := range []struct {
		name     string
		err      error
		wantHTTP int
		wantCode string
	}{
		{"missing_subject", identity.ErrMissingSubject, 500, "internal"},
		{"expired", identity.ErrExpired, 401, "unauthorized"},
		{"invalid", identity.ErrInvalid, 401, "unauthorized"},
		{"scope_denied", identity.ErrScopeDenied, 403, "forbidden"},
		{"exchange_denied", identity.ErrExchangeDenied, 403, "forbidden"},
		{"invalid_reply", identity.ErrInvalidReply, 502, "invalid_reply"},
		{"timeout", context.DeadlineExceeded, 504, "timeout"},
		{"canceled_live_parent", context.Canceled, 503, "dependency_unavailable"},
		{"unavailable", identity.ErrUnavailable, 503, "dependency_unavailable"},
	} {
		t.Run("exchange/"+tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/op", nil)
			delegation.WriteExchangeProblem(w, r, tc.err)
			checkProblem(t, w, tc.wantHTTP, tc.wantCode)
		})
	}
	t.Run("exchange/parent_canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/op", nil)
		delegation.WriteExchangeProblem(w, r, context.Canceled)
		if w.Body.Len() != 0 {
			t.Fatalf("canceled parent wrote response: %s", w.Body.String())
		}
	})

	now := time.Unix(1_700_000_000, 0)
	liveCreds := delegation.Credentials{Access: identity.Access{ExpiresAt: now.Add(time.Minute)}}
	expiredCreds := delegation.Credentials{Access: identity.Access{ExpiresAt: now.Add(-time.Second)}}
	uncommitted := metadata.Pairs("write-outcome", "uncommitted")

	for _, tc := range []struct {
		name     string
		creds    delegation.Credentials
		trailer  metadata.MD
		err      error
		wantHTTP int
		wantCode string
	}{
		{"invalid_arg", liveCreds, nil, status.Error(codes.InvalidArgument, "InvalidArgument"), 400, "invalid_request"},
		{"denied", liveCreds, nil, status.Error(codes.PermissionDenied, "PermissionDenied"), 403, "forbidden"},
		{"mismatch", liveCreds, nil, status.Error(codes.FailedPrecondition, "FailedPrecondition"), 422, "idempotency_payload_mismatch"},
		{"unauth_live", liveCreds, nil, status.Error(codes.Unauthenticated, "Unauthenticated"), 503, "dependency_unavailable"},
		{"unauth_expired", expiredCreds, nil, status.Error(codes.Unauthenticated, "Unauthenticated"), 401, "unauthorized"},
		{"unavail_uncommitted", liveCreds, uncommitted, status.Error(codes.Unavailable, "Unavailable"), 503, "dependency_unavailable"},
		{"unavail_unknown", liveCreds, nil, status.Error(codes.Unavailable, "Unavailable"), 500, "outcome_unknown"},
		{"exhausted_uncommitted", liveCreds, uncommitted, status.Error(codes.ResourceExhausted, "ResourceExhausted"), 503, "dependency_unavailable"},
		{"exhausted_unknown", liveCreds, nil, status.Error(codes.ResourceExhausted, "ResourceExhausted"), 500, "outcome_unknown"},
		{"deadline_uncommitted", liveCreds, uncommitted, status.Error(codes.DeadlineExceeded, "DeadlineExceeded"), 504, "timeout"},
		{"deadline_unknown", liveCreds, nil, status.Error(codes.DeadlineExceeded, "DeadlineExceeded"), 500, "outcome_unknown"},
		{"canceled_live", liveCreds, nil, status.Error(codes.Canceled, "Canceled"), 500, "outcome_unknown"},
		{"internal", liveCreds, nil, status.Error(codes.Internal, "Internal"), 500, "outcome_unknown"},
	} {
		t.Run("write/"+tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/op", nil)
			delegation.WriteRPCWriteProblem(w, r, delegation.RPCFailure{
				Err:     tc.err,
				Creds:   tc.creds,
				Trailer: tc.trailer,
				Now:     func() time.Time { return now },
			})
			checkProblem(t, w, tc.wantHTTP, tc.wantCode)
		})
	}
	t.Run("write/canceled_parent", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/op", nil)
		delegation.WriteRPCWriteProblem(w, r, delegation.RPCFailure{
			Err:   status.Error(codes.Canceled, "Canceled"),
			Creds: liveCreds,
			Now:   func() time.Time { return now },
		})
		if w.Body.Len() != 0 {
			t.Fatalf("canceled parent wrote write problem: %s", w.Body.String())
		}
	})

	for _, tc := range []struct {
		name     string
		creds    delegation.Credentials
		trailer  metadata.MD
		err      error
		wantHTTP int
		wantCode string
	}{
		{"invalid_arg", liveCreds, nil, status.Error(codes.InvalidArgument, "InvalidArgument"), 400, "invalid_request"},
		{"denied", liveCreds, nil, status.Error(codes.PermissionDenied, "PermissionDenied"), 403, "forbidden"},
		{"not_found", liveCreds, nil, status.Error(codes.NotFound, "NotFound"), 404, "not_found"},
		{"unauth_live", liveCreds, nil, status.Error(codes.Unauthenticated, "Unauthenticated"), 503, "dependency_unavailable"},
		{"unauth_expired", expiredCreds, nil, status.Error(codes.Unauthenticated, "Unauthenticated"), 401, "unauthorized"},
		{"unavailable", liveCreds, nil, status.Error(codes.Unavailable, "Unavailable"), 503, "dependency_unavailable"},
		{"exhausted_uncommitted", liveCreds, uncommitted, status.Error(codes.ResourceExhausted, "ResourceExhausted"), 503, "dependency_unavailable"},
		{"exhausted_oversize", liveCreds, nil, status.Error(codes.ResourceExhausted, "ResourceExhausted"), 502, "invalid_reply"},
		{"deadline", liveCreds, nil, status.Error(codes.DeadlineExceeded, "DeadlineExceeded"), 504, "timeout"},
		{"canceled_live", liveCreds, nil, status.Error(codes.Canceled, "Canceled"), 500, "internal"},
	} {
		t.Run("read/"+tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/op/1", nil)
			delegation.WriteRPCReadProblem(w, r, delegation.RPCFailure{
				Err:     tc.err,
				Creds:   tc.creds,
				Trailer: tc.trailer,
				Now:     func() time.Time { return now },
			})
			checkProblem(t, w, tc.wantHTTP, tc.wantCode)
		})
	}
	t.Run("read/canceled_parent", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/op/1", nil)
		delegation.WriteRPCReadProblem(w, r, delegation.RPCFailure{
			Err:   status.Error(codes.Canceled, "Canceled"),
			Creds: liveCreds,
			Now:   func() time.Time { return now },
		})
		if w.Body.Len() != 0 {
			t.Fatalf("canceled parent wrote read problem: %s", w.Body.String())
		}
	})
}
