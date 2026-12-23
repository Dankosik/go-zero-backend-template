package delegation_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/MicahParks/jwkset"
	"github.com/golang-jwt/jwt/v5"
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
		"root_method":   {Peers: map[string]delegation.PeerPolicy{"portal.test": {Methods: map[string]delegation.Grant{"/": delegation.ServiceOnly}}}},
		"single_method": {Peers: map[string]delegation.PeerPolicy{"portal.test": {Methods: map[string]delegation.Grant{"/svc": delegation.ServiceOnly}}}},
		"empty_op":      {Peers: map[string]delegation.PeerPolicy{"portal.test": {Methods: map[string]delegation.Grant{"/svc/": delegation.ServiceOnly}}}},
		"extra_slash":   {Peers: map[string]delegation.PeerPolicy{"portal.test": {Methods: map[string]delegation.Grant{"/a/b/c": delegation.ServiceOnly}}}},
		"spaced_method": {Peers: map[string]delegation.PeerPolicy{"portal.test": {Methods: map[string]delegation.Grant{"/svc /Op": delegation.ServiceOnly}}}},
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
	if addr := os.Getenv("TEST_DELEG_ADDR"); addr != "" {
		dir := os.Getenv("TEST_DELEG_DIR")
		issuerURL := os.Getenv("TEST_DELEG_ISSUER")
		caPEM, err := os.ReadFile(filepath.Join(dir, "oidc-ca.pem"))
		if err != nil {
			t.Fatal(err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(caPEM) {
			t.Fatal("bad oidc ca")
		}
		trust, err := identity.NewTrust(identity.Config{
			Issuer: issuerURL, Roots: roots,
			RefreshInterval: 50 * time.Millisecond, MaxAge: time.Hour, Timeout: 800 * time.Millisecond, MaxBytes: 16 << 10,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer trust.Close()

		guard, err := delegation.NewServer(trust, delegation.ServerConfig{
			Audience: "target-rpc",
			Peers: map[string]delegation.PeerPolicy{
				"portal.test": {
					ClientID: "portal-api",
					Methods: map[string]delegation.Grant{
						health.Health_Check_FullMethodName: delegation.RequiresUser,
					},
				},
				"other.test": {
					ClientID: "other-api",
					Methods: map[string]delegation.Grant{
						health.Health_Check_FullMethodName: delegation.RequiresUser,
					},
				},
				"probe.test": {
					Methods: map[string]delegation.Grant{
						health.Health_Check_FullMethodName: delegation.ServiceOnly,
					},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		files := peer.TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "server.pem"),
			KeyFile:  filepath.Join(dir, "server.key"),
		}
		c := local.Server{ListenOn: addr, TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 4000}
		server, err := peer.NewTLSServer("target", c, files, guard.AllowedPeers(), func(*grpc.Server) {}, peer.WithUnaryInterceptors(
			guard.UnaryServerInterceptor(),
			func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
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
		defer server.Stop()
		if err := server.Serve(t.Context()); err != nil {
			t.Fatal(err)
		}
		return
	}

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
	sign := func(claims jwt.MapClaims) string {
		tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
		tok.Header["typ"] = "at+jwt"
		tok.Header["kid"] = "k1"
		raw, err := tok.SignedString(priv)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	var certsMode atomic.Int32
	releaseCerts := make(chan struct{})
	defer close(releaseCerts)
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
			_ = json.NewEncoder(w).Encode(jwkset.JWKSMarshal{Keys: []jwkset.JWKMarshal{jwk.Marshal()}})
		case "/realms/test/protocol/openid-connect/token":
			if err := r.ParseForm(); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			nowSec := time.Now().Unix()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": sign(jwt.MapClaims{
					"iss": issuerURL, "aud": r.PostForm.Get("audience"),
					"client_id": "portal-api", "azp": "portal-api",
					"sub": "user-1", "sid": "sess-1", "jti": "jti-2",
					"scope": r.PostForm.Get("scope"), "iat": nowSec, "exp": nowSec + 30,
				}),
				"token_type":        "Bearer",
				"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer oidcSrv.Close()
	issuerURL = oidcSrv.URL + "/realms/test"

	dir := t.TempDir()
	writeTestPKI(t, dir, "portal.test", "other.test", "probe.test")
	if err := os.WriteFile(filepath.Join(dir, "oidc-ca.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: oidcSrv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	cmd := exec.Command(os.Args[0], "-test.run=^TestDelegationEndToEndOverMTLS$")
	cmd.Env = append(os.Environ(), "TEST_DELEG_ADDR="+addr, "TEST_DELEG_DIR="+dir, "TEST_DELEG_ISSUER="+issuerURL)
	var logs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &logs, &logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Error(err)
		}
		guard := time.AfterFunc(5*time.Second, func() { cmd.Process.Kill() })
		defer guard.Stop()
		if err := cmd.Wait(); err != nil {
			t.Fatalf("delegation server failed: %v\n%s", err, logs.String())
		}
	})

	roots := x509.NewCertPool()
	roots.AddCert(oidcSrv.Certificate())
	trust, err := identity.NewTrust(identity.Config{
		Issuer: issuerURL, Roots: roots,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second, MaxBytes: 16 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer trust.Close()

	ex, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: "portal-secret", Timeout: time.Second, MaxBytes: 8192,
		Targets: map[string]delegation.Target{"target": {Audience: "target-rpc"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	auth, err := identity.Bearer(trust, identity.Profile{ClientID: "web", Audience: "portal-api"}, "items.read")
	if err != nil {
		t.Fatal(err)
	}
	nowSec := time.Now().Unix()
	subjectTok := sign(jwt.MapClaims{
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
	authedCtx := <-authedCtxCh

	creds, err := ex.Exchange(authedCtx, "target", "items.write")
	if err != nil {
		t.Fatalf("exchange failed: %v", err)
	}
	if strings.Contains(fmt.Sprintf("%v %+v %#v", ex, ex, ex), "portal-secret") {
		t.Fatal("Exchanger leaked secret in formatting")
	}
	if !ex.HasTarget("target") || ex.HasTarget("missing") {
		t.Fatal("HasTarget did not match configured targets")
	}
	if strings.Contains(fmt.Sprintf("%v %+v %#v", creds, creds, creds), "eyJ") {
		t.Fatal("Credentials leaked JWT in formatting")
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

	unknownKeyTok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss": issuerURL, "aud": "target-rpc", "client_id": "portal-api", "azp": "portal-api",
		"sub": "user-1", "sid": "sess-1", "jti": "jti-jwks", "scope": "items.write",
		"iat": nowSec, "exp": nowSec + 30,
	})
	unknownKeyTok.Header["typ"] = "at+jwt"
	unknownKeyTok.Header["kid"] = "k-unknown"
	unknownKeyRaw, err := unknownKeyTok.SignedString(priv)
	if err != nil {
		t.Fatal(err)
	}
	unknownCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+unknownKeyRaw))

	time.Sleep(60 * time.Millisecond)
	certsMode.Store(1)
	var trailer metadata.MD
	if _, err := portalClient.Check(unknownCtx, &health.HealthCheckRequest{}, grpc.Trailer(&trailer)); status.Code(err) != codes.Unavailable || !delegation.Uncommitted(trailer) {
		t.Fatalf("receiver JWKS outage returned %v trailer=%v, want Unavailable+uncommitted", err, trailer)
	}

	time.Sleep(60 * time.Millisecond)
	certsMode.Store(2)
	timeoutCtx, cancel := context.WithTimeout(unknownCtx, 250*time.Millisecond)
	defer cancel()
	if _, err := portalClient.Check(timeoutCtx, &health.HealthCheckRequest{}); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("receiver JWKS timeout returned %v, want DeadlineExceeded", err)
	}
	certsMode.Store(0)
}

func TestWriteExchangeProblem(t *testing.T) {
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
		{"unavailable", identity.ErrUnavailable, 503, "dependency_unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/op", nil)
			delegation.WriteExchangeProblem(w, r, tc.err)
			var p struct {
				Status int
				Code   string
			}
			if w.Code != tc.wantHTTP || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Code != tc.wantCode {
				t.Fatalf("%s: got %d %s, want %d %s", tc.name, w.Code, p.Code, tc.wantHTTP, tc.wantCode)
			}
			if tc.wantHTTP == 401 && w.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Fatalf("%s: missing Bearer challenge", tc.name)
			}
		})
	}
	t.Run("parent_canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/op", nil)
		delegation.WriteExchangeProblem(w, r, context.Canceled)
		if w.Body.Len() != 0 {
			t.Fatalf("canceled parent wrote response: %s", w.Body.String())
		}
	})
}

func TestWriteRPCProblems(t *testing.T) {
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
			var p struct {
				Status int
				Code   string
			}
			if w.Code != tc.wantHTTP || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Code != tc.wantCode {
				t.Fatalf("%s: got %d %s, want %d %s", tc.name, w.Code, p.Code, tc.wantHTTP, tc.wantCode)
			}
			if tc.wantHTTP == 401 && w.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Fatalf("%s: missing Bearer challenge", tc.name)
			}
		})
	}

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
			var p struct {
				Status int
				Code   string
			}
			if w.Code != tc.wantHTTP || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Code != tc.wantCode {
				t.Fatalf("%s: got %d %s, want %d %s", tc.name, w.Code, p.Code, tc.wantHTTP, tc.wantCode)
			}
			if tc.wantHTTP == 401 && w.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Fatalf("%s: missing Bearer challenge", tc.name)
			}
		})
	}
}

type writeService interface {
	Create(context.Context, *health.HealthCheckRequest) (*health.HealthCheckResponse, error)
}

type writeHandler func(context.Context, *health.HealthCheckRequest) (*health.HealthCheckResponse, error)

func (fn writeHandler) Create(ctx context.Context, req *health.HealthCheckRequest) (*health.HealthCheckResponse, error) {
	return fn(ctx, req)
}

const writeCreateMethod = "/test.v1.Write/Create"

var writeServiceDesc = grpc.ServiceDesc{
	ServiceName: "test.v1.Write",
	HandlerType: (*writeService)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "Create",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := new(health.HealthCheckRequest)
				if err := dec(in); err != nil {
					return nil, err
				}
				svc, ok := srv.(writeService)
				if !ok {
					return nil, status.Error(codes.Internal, "invalid handler")
				}
				if interceptor == nil {
					return svc.Create(ctx, in)
				}
				info := &grpc.UnaryServerInfo{Server: srv, FullMethod: writeCreateMethod}
				return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
					msg, ok := req.(*health.HealthCheckRequest)
					if !ok {
						return nil, status.Error(codes.Internal, "invalid request")
					}
					return svc.Create(ctx, msg)
				})
			},
		},
	},
}

func TestDelegatedWriteShutdownAndOverloadOverNetwork(t *testing.T) {
	dir := t.TempDir()
	writeTestPKI(t, dir, "portal.test")

	lis, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}

	guard, err := delegation.NewServer(nil, delegation.ServerConfig{
		Peers: map[string]delegation.PeerPolicy{
			"portal.test": {
				Methods: map[string]delegation.Grant{
					health.Health_Check_FullMethodName: delegation.ServiceOnly,
					writeCreateMethod:                  delegation.ServiceOnly,
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{}, 4)
	var gateMu sync.Mutex
	release := make(chan struct{})
	mode := ""
	setGate := func(next string, resetRelease bool) {
		gateMu.Lock()
		mode = next
		if resetRelease {
			release = make(chan struct{})
		}
		gateMu.Unlock()
	}
	getGate := func() (string, chan struct{}) {
		gateMu.Lock()
		defer gateMu.Unlock()
		return mode, release
	}
	unblockGate := func() {
		gateMu.Lock()
		select {
		case <-release:
		default:
			close(release)
		}
		gateMu.Unlock()
	}

	srv, err := peer.NewTLSServer("target", local.Server{
		ListenOn: addr, TimeoutMillis: 1200, MaxBytes: 4096, MaxConcurrent: 1, ShutdownWaitMillis: 4000,
	}, peer.TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, "server.pem"),
		KeyFile:  filepath.Join(dir, "server.key"),
	}, guard.AllowedPeers(), func(g *grpc.Server) {
		g.RegisterService(&writeServiceDesc, writeHandler(func(ctx context.Context, _ *health.HealthCheckRequest) (*health.HealthCheckResponse, error) {
			curMode, curRelease := getGate()
			switch curMode {
			case "hold":
				entered <- struct{}{}
				<-curRelease
			case "expire":
				entered <- struct{}{}
				<-ctx.Done()
				<-curRelease
			}
			return &health.HealthCheckResponse{Status: health.HealthCheckResponse_SERVING}, nil
		}))
	}, peer.WithUnaryInterceptors(guard.UnaryServerInterceptor()))
	if err != nil {
		t.Fatal(err)
	}

	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(t.Context()) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-serveDone; err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(unblockGate)

	conn, err := rpcclient.ConnectTLS("target",
		rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2500, MaxBytes: 4096},
		rpcclient.Target{Target: addr, TimeoutMillis: 1200},
		peer.TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "portal.test.pem"),
			KeyFile:  filepath.Join(dir, "portal.test.key"),
		},
		"server.test",
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for deadline := time.Now().Add(5 * time.Second); !rpcclient.Ready(t.Context(), conn); time.Sleep(15 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("delegation TLS server did not become ready")
		}
	}

	invokeWrite := func(ctx context.Context, opts ...grpc.CallOption) (*health.HealthCheckResponse, error) {
		out := new(health.HealthCheckResponse)
		err := conn.Invoke(ctx, writeCreateMethod, &health.HealthCheckRequest{}, out, opts...)
		return out, err
	}

	now := time.Now()
	liveCreds := delegation.Credentials{Access: identity.Access{ExpiresAt: now.Add(time.Minute)}}
	checkWriteHTTP := func(t *testing.T, trailer metadata.MD, rpcErr error, wantHTTP int, wantCode string) {
		t.Helper()
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/op", nil)
		delegation.WriteRPCWriteProblem(w, r, delegation.RPCFailure{
			Err:     rpcErr,
			Creds:   liveCreds,
			Trailer: trailer,
			Now:     func() time.Time { return now },
		})
		var p struct {
			Code string
		}
		if w.Code != wantHTTP || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Code != wantCode {
			t.Fatalf("WriteRPCWriteProblem = %d %s, want %d %s (rpcErr=%v trailer=%v)", w.Code, p.Code, wantHTTP, wantCode, rpcErr, trailer)
		}
	}

	setGate("hold", false)
	firstDone := make(chan error, 1)
	go func() {
		_, err := invokeWrite(t.Context())
		firstDone <- err
	}()
	select {
	case <-entered:
	case err := <-firstDone:
		t.Fatalf("first held call returned early: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("first held call did not enter handler")
	}

	var overloadTrailer metadata.MD
	_, overloadErr := invokeWrite(t.Context(), grpc.Trailer(&overloadTrailer))
	if status.Code(overloadErr) != codes.ResourceExhausted || !delegation.Uncommitted(overloadTrailer) {
		t.Fatalf("overload = (%v, %v), want ResourceExhausted + uncommitted", overloadErr, overloadTrailer)
	}
	checkWriteHTTP(t, overloadTrailer, overloadErr, http.StatusServiceUnavailable, "dependency_unavailable")

	unblockGate()
	if err := <-firstDone; err != nil {
		t.Fatalf("first held call = %v, want nil", err)
	}

	setGate("expire", true)
	expireCtx, cancelExpire := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancelExpire()
	var expireTrailer metadata.MD
	expireDone := make(chan error, 1)
	go func() {
		_, err := invokeWrite(expireCtx, grpc.Trailer(&expireTrailer))
		expireDone <- err
	}()
	select {
	case <-entered:
	case err := <-expireDone:
		t.Fatalf("expiring call failed before entering handler: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("expiring call did not enter handler")
	}
	expireErr := <-expireDone
	if status.Code(expireErr) != codes.DeadlineExceeded || delegation.Uncommitted(expireTrailer) {
		t.Fatalf("mid-execution expiry = (%v, %v), want DeadlineExceeded without uncommitted", expireErr, expireTrailer)
	}
	checkWriteHTTP(t, expireTrailer, expireErr, http.StatusInternalServerError, "outcome_unknown")
	var heldSlotTrailer metadata.MD
	if _, err := invokeWrite(t.Context(), grpc.Trailer(&heldSlotTrailer)); status.Code(err) != codes.ResourceExhausted || !delegation.Uncommitted(heldSlotTrailer) {
		t.Fatalf("slot released before expired handler exited: err=%v trailer=%v", err, heldSlotTrailer)
	}
	unblockGate()
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		setGate("", false)
		if _, err := invokeWrite(t.Context()); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("slot did not reopen after expired handler exited")
		}
	}

	setGate("hold", true)
	type callRes struct {
		resp *health.HealthCheckResponse
		err  error
	}
	inFlight := make(chan callRes, 1)
	go func() {
		resp, err := invokeWrite(t.Context())
		inFlight <- callRes{resp, err}
	}()
	select {
	case <-entered:
	case res := <-inFlight:
		t.Fatalf("in-flight call returned before Stop: %+v", res)
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight call did not enter handler")
	}

	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		srv.Stop()
	}()
	time.Sleep(50 * time.Millisecond)

	unblockGate()
	got := <-inFlight
	if got.err != nil || got.resp.GetStatus() != health.HealthCheckResponse_SERVING {
		t.Fatalf("in-flight RPC lost result on Stop: resp=%v err=%v", got.resp, got.err)
	}
	<-stopDone
}
