package invitationsrpc_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"example.com/backend/examples/invitations/internal/svc"
	invitationsrpc "example.com/backend/examples/invitations/rpc"
	"example.com/backend/examples/invitations/rpc/gen/invitationsv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"

	"github.com/MicahParks/jwkset"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type stubClient struct {
	fn func(context.Context, *invitationsv1.CreateInvitationRequest, ...grpc.CallOption) (*invitationsv1.CreateInvitationResponse, error)
}

func (s stubClient) CreateInvitation(ctx context.Context, req *invitationsv1.CreateInvitationRequest, opts ...grpc.CallOption) (*invitationsv1.CreateInvitationResponse, error) {
	return s.fn(ctx, req, opts...)
}

func TestHandlerAndPortalValidation(t *testing.T) {
	if _, err := invitationsrpc.NewHandler("", svc.Invitations{}); err == nil {
		t.Fatal("accepted empty team ID")
	}
	if _, err := invitationsrpc.NewHandler(uuid.NewString(), svc.Invitations{}); err == nil {
		t.Fatal("accepted nil database pool")
	}
	var nilHandler *invitationsrpc.Handler
	if _, err := nilHandler.CreateInvitation(t.Context(), &invitationsv1.CreateInvitationRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("nil handler = %v, want Unavailable", err)
	}
	var zeroHandler invitationsrpc.Handler
	if _, err := zeroHandler.CreateInvitation(t.Context(), &invitationsv1.CreateInvitationRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("zero handler = %v, want Unavailable", err)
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
	oidcSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/realms/test/protocol/openid-connect/certs":
			_ = json.NewEncoder(w).Encode(jwkset.JWKSMarshal{Keys: []jwkset.JWKMarshal{jwk.Marshal()}})
		case "/realms/test/protocol/openid-connect/token":
			if err := r.ParseForm(); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			now := time.Now().Unix()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": sign(jwt.MapClaims{
					"iss": issuerURL, "aud": "invitations-rpc", "client_id": "portal-api", "azp": "portal-api",
					"sub": "admin", "sid": "s1", "jti": uuid.NewString(),
					"scope": r.PostForm.Get("scope"), "iat": now, "exp": now + 30,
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
		Targets: map[string]delegation.Target{"invitations": {Audience: "invitations-rpc"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	certFile, keyFile := dir+"/s.pem", dir+"/s.key"
	writeSelfSigned(t, certFile, keyFile)

	var rpcErr error
	var rpcReply *invitationsv1.CreateInvitationResponse
	var rpcTrailer metadata.MD
	client := stubClient{fn: func(_ context.Context, _ *invitationsv1.CreateInvitationRequest, opts ...grpc.CallOption) (*invitationsv1.CreateInvitationResponse, error) {
		if len(opts) != 2 {
			return nil, errors.New("missing per-RPC credentials or trailer option")
		}
		for _, opt := range opts {
			if tOpt, ok := opt.(grpc.TrailerCallOption); ok && rpcTrailer != nil {
				*tOpt.TrailerAddr = rpcTrailer
			}
		}
		return rpcReply, rpcErr
	}}
	if _, err := invitationsrpc.MountPortal(t.Context(), invitationsrpc.PortalConfig{
		Server:     local.Server{ListenOn: "127.0.0.1:8443", TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 5000},
		TLS:        web.TLS{CertFile: certFile, KeyFile: keyFile},
		Profile:    identity.Profile{ClientID: "frontend-web", Audience: "portal-api"},
		TargetName: "missing-target",
	}, trust, ex, client); err == nil {
		t.Fatal("accepted unknown target name in MountPortal")
	}
	nowFn := time.Now
	srv, err := invitationsrpc.MountPortal(t.Context(), invitationsrpc.PortalConfig{
		Server:     local.Server{ListenOn: "127.0.0.1:8443", TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 5000},
		TLS:        web.TLS{CertFile: certFile, KeyFile: keyFile},
		Profile:    identity.Profile{ClientID: "frontend-web", Audience: "portal-api"},
		TargetName: "invitations",
		Now:        func() time.Time { return nowFn() },
	}, trust, ex, client)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Routes.Stop()
	router, err := rest.NewServerless(srv.Routes)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().Unix()
	fullTok := sign(jwt.MapClaims{
		"iss": issuerURL, "aud": "portal-api", "client_id": "frontend-web", "azp": "frontend-web",
		"sub": "admin", "sid": "s1", "jti": uuid.NewString(),
		"scope": "invitations.get invitations.create", "iat": now - 5, "exp": now + 120,
	})
	readTok := sign(jwt.MapClaims{
		"iss": issuerURL, "aud": "portal-api", "client_id": "frontend-web", "azp": "frontend-web",
		"sub": "admin", "sid": "s1", "jti": uuid.NewString(),
		"scope": "invitations.get", "iat": now - 5, "exp": now + 120,
	})

	call := func(tok, key, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/invitations", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+tok)
		r.Header.Set("Content-Type", "application/json")
		if key != "" {
			r.Header.Set("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		router.Serve(w, r)
		return w
	}

	key := `"` + uuid.NewString() + `"`
	if w := call(readTok, key, "{"); w.Code != http.StatusForbidden {
		t.Fatalf("read-only scope HTTP %d, want 403", w.Code)
	}
	if w := call(fullTok, "bad", `{"email":"alex@example.test"}`); w.Code != http.StatusBadRequest {
		t.Fatalf("bad key HTTP %d, want 400", w.Code)
	}

	createdID := uuid.NewString()
	rpcReply, rpcErr = &invitationsv1.CreateInvitationResponse{Id: new(createdID)}, nil
	w := call(fullTok, key, `{"email":"alex@example.test"}`)
	if w.Code != http.StatusCreated || w.Header().Get("Location") != "/v1/invitations/"+createdID {
		t.Fatalf("created HTTP %d loc=%q", w.Code, w.Header().Get("Location"))
	}

	for _, tc := range []struct {
		name     string
		reply    *invitationsv1.CreateInvitationResponse
		err      error
		trailer  metadata.MD
		advance  time.Duration
		wantHTTP int
		wantCode string
	}{
		{"invalid_id", &invitationsv1.CreateInvitationResponse{Id: new("not-a-uuid")}, nil, nil, 0, 502, "invalid_reply"},
		{"invalid_arg", nil, status.Error(codes.InvalidArgument, "InvalidArgument"), nil, 0, 400, "invalid_request"},
		{"denied", nil, status.Error(codes.PermissionDenied, "PermissionDenied"), nil, 0, 403, "forbidden"},
		{"mismatch", nil, status.Error(codes.FailedPrecondition, "FailedPrecondition"), nil, 0, 422, "idempotency_payload_mismatch"},
		{"unauth_unexpired", nil, status.Error(codes.Unauthenticated, "Unauthenticated"), nil, 0, 503, "dependency_unavailable"},
		{"unauth_expired", nil, status.Error(codes.Unauthenticated, "Unauthenticated"), nil, time.Minute, 401, "unauthorized"},
		{"unavailable_uncommitted", nil, status.Error(codes.Unavailable, "Unavailable"), metadata.Pairs("write-outcome", "uncommitted"), 0, 503, "dependency_unavailable"},
		{"unavailable_unconfirmed", nil, status.Error(codes.Unavailable, "Unavailable"), nil, 0, 500, "outcome_unknown"},
		{"deadline_unknown", nil, status.Error(codes.DeadlineExceeded, "DeadlineExceeded"), nil, 0, 500, "outcome_unknown"},
		{"internal_unknown", nil, status.Error(codes.Internal, "Internal"), nil, 0, 500, "outcome_unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rpcReply, rpcErr, rpcTrailer = tc.reply, tc.err, tc.trailer
			nowFn = func() time.Time { return time.Now().Add(tc.advance) }
			defer func() { nowFn = time.Now }()
			w := call(fullTok, key, `{"email":"alex@example.test"}`)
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

func writeSelfSigned(t *testing.T, certPath, keyPath string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"portal.test"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), 0600); err != nil {
		t.Fatal(err)
	}
}
