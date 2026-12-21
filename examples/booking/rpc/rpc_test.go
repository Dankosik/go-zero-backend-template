package bookingrpc_test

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

	bookingrpc "example.com/backend/examples/booking/rpc"
	"example.com/backend/examples/booking/rpc/gen/bookingv1"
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

type stubBookingClient struct {
	createFn func(context.Context, *bookingv1.CreateReservationRequest, ...grpc.CallOption) (*bookingv1.CreateReservationResponse, error)
	getFn    func(context.Context, *bookingv1.GetReservationRequest, ...grpc.CallOption) (*bookingv1.GetReservationResponse, error)
}

func (s stubBookingClient) CreateReservation(ctx context.Context, req *bookingv1.CreateReservationRequest, opts ...grpc.CallOption) (*bookingv1.CreateReservationResponse, error) {
	return s.createFn(ctx, req, opts...)
}

func (s stubBookingClient) GetReservation(ctx context.Context, req *bookingv1.GetReservationRequest, opts ...grpc.CallOption) (*bookingv1.GetReservationResponse, error) {
	return s.getFn(ctx, req, opts...)
}

func TestBookingRPCValidation(t *testing.T) {
	if _, err := bookingrpc.NewHandler(nil); err == nil {
		t.Fatal("accepted nil database pool")
	}
	var nilHandler *bookingrpc.Handler
	if _, err := nilHandler.CreateReservation(t.Context(), &bookingv1.CreateReservationRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("nil handler create = %v, want Unavailable", err)
	}
	if _, err := nilHandler.GetReservation(t.Context(), &bookingv1.GetReservationRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("nil handler get = %v, want Unavailable", err)
	}
	var zeroHandler bookingrpc.Handler
	if _, err := zeroHandler.CreateReservation(t.Context(), &bookingv1.CreateReservationRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("zero handler create = %v, want Unavailable", err)
	}
	if _, err := zeroHandler.GetReservation(t.Context(), &bookingv1.GetReservationRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("zero handler get = %v, want Unavailable", err)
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
					"iss": issuerURL, "aud": "booking-rpc", "client_id": "booking-portal", "azp": "booking-portal",
					"sub": "employee", "sid": "s1", "jti": uuid.NewString(),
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
		ClientID: "booking-portal", ClientSecret: "portal-secret", Timeout: time.Second, MaxBytes: 8192,
		Targets: map[string]delegation.Target{"booking": {Audience: "booking-rpc"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	certFile, keyFile := dir+"/s.pem", dir+"/s.key"
	writeBookingSelfSigned(t, certFile, keyFile)

	var rpcErr error
	var rpcReply *bookingv1.CreateReservationResponse
	var getErr error
	var getReply *bookingv1.GetReservationResponse
	var rpcTrailer metadata.MD
	applyTrailer := func(opts []grpc.CallOption) error {
		if len(opts) != 2 {
			return errors.New("missing per-RPC credentials or trailer option")
		}
		for _, opt := range opts {
			if tOpt, ok := opt.(grpc.TrailerCallOption); ok && rpcTrailer != nil {
				*tOpt.TrailerAddr = rpcTrailer
			}
		}
		return nil
	}
	client := stubBookingClient{
		createFn: func(_ context.Context, _ *bookingv1.CreateReservationRequest, opts ...grpc.CallOption) (*bookingv1.CreateReservationResponse, error) {
			if err := applyTrailer(opts); err != nil {
				return nil, err
			}
			return rpcReply, rpcErr
		},
		getFn: func(_ context.Context, _ *bookingv1.GetReservationRequest, opts ...grpc.CallOption) (*bookingv1.GetReservationResponse, error) {
			if err := applyTrailer(opts); err != nil {
				return nil, err
			}
			return getReply, getErr
		},
	}
	if _, err := bookingrpc.MountPortal(t.Context(), bookingrpc.PortalConfig{
		Server:     local.Server{ListenOn: "127.0.0.1:8444", TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 5000},
		TLS:        web.TLS{CertFile: certFile, KeyFile: keyFile},
		Profile:    identity.Profile{ClientID: "booking-web", Audience: "booking-portal"},
		TargetName: "missing-target",
	}, trust, ex, client); err == nil {
		t.Fatal("accepted unknown target name in MountPortal")
	}
	nowFn := time.Now
	srv, err := bookingrpc.MountPortal(t.Context(), bookingrpc.PortalConfig{
		Server:     local.Server{ListenOn: "127.0.0.1:8444", TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 5000},
		TLS:        web.TLS{CertFile: certFile, KeyFile: keyFile},
		Profile:    identity.Profile{ClientID: "booking-web", Audience: "booking-portal"},
		TargetName: "booking",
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
		"iss": issuerURL, "aud": "booking-portal", "client_id": "booking-web", "azp": "booking-web",
		"sub": "employee", "sid": "s1", "jti": uuid.NewString(),
		"scope": "booking.read booking.write", "iat": now - 5, "exp": now + 120,
	})
	readTok := sign(jwt.MapClaims{
		"iss": issuerURL, "aud": "booking-portal", "client_id": "booking-web", "azp": "booking-web",
		"sub": "employee", "sid": "s1", "jti": uuid.NewString(),
		"scope": "booking.read", "iat": now - 5, "exp": now + 120,
	})

	call := func(tok, key, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/reservations", strings.NewReader(body))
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
	badBody := strings.NewReader("{")
	badReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/reservations", badBody)
	badReq.Header.Set("Authorization", "Bearer "+readTok)
	badReq.Header.Set("Content-Type", "application/json")
	badReq.Header.Set("Idempotency-Key", "bad")
	badW := httptest.NewRecorder()
	router.Serve(badW, badReq)
	if badW.Code != http.StatusForbidden || badBody.Len() != 1 || badW.Header().Get("Connection") != "close" {
		t.Fatalf("read-only scope with bad key/body: HTTP %d unread=%d conn=%q", badW.Code, badBody.Len(), badW.Header().Get("Connection"))
	}
	if w := call(fullTok, "bad", `{"room":"R1"}`); w.Code != http.StatusBadRequest {
		t.Fatalf("bad key HTTP %d, want 400", w.Code)
	}

	createdID := uuid.NewString()
	rpcReply, rpcErr = &bookingv1.CreateReservationResponse{Id: new(createdID)}, nil
	w := call(fullTok, key, `{"room":"R1"}`)
	if w.Code != http.StatusCreated || w.Header().Get("Location") != "/v1/reservations/"+createdID {
		t.Fatalf("created HTTP %d loc=%q", w.Code, w.Header().Get("Location"))
	}
	getReply, getErr = &bookingv1.GetReservationResponse{Id: new(createdID), Room: new("R1")}, nil
	for _, tok := range []string{fullTok, readTok} {
		getReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, w.Header().Get("Location"), nil)
		getReq.Header.Set("Authorization", "Bearer "+tok)
		getW := httptest.NewRecorder()
		router.Serve(getW, getReq)
		var got struct{ ID, Room string }
		if getW.Code != http.StatusOK || getW.Header().Get("Cache-Control") != "no-store" ||
			json.Unmarshal(getW.Body.Bytes(), &got) != nil || got.ID != createdID || got.Room != "R1" {
			t.Fatalf("GET Location HTTP %d body=%s", getW.Code, getW.Body.String())
		}
	}
	for _, tc := range []struct {
		name     string
		reply    *bookingv1.GetReservationResponse
		err      error
		trailer  metadata.MD
		wantHTTP int
		wantCode string
	}{
		{"bad_reply", &bookingv1.GetReservationResponse{Id: new(createdID), Room: new("")}, nil, nil, 502, "invalid_reply"},
		{"not_found", nil, status.Error(codes.NotFound, "NotFound"), nil, 404, "not_found"},
		{"denied", nil, status.Error(codes.PermissionDenied, "PermissionDenied"), nil, 403, "forbidden"},
		{"exhausted_busy", nil, status.Error(codes.ResourceExhausted, "ResourceExhausted"), metadata.Pairs("write-outcome", "uncommitted"), 503, "dependency_unavailable"},
		{"exhausted_oversize", nil, status.Error(codes.ResourceExhausted, "ResourceExhausted"), nil, 502, "invalid_reply"},
		{"timeout", nil, status.Error(codes.DeadlineExceeded, "DeadlineExceeded"), nil, 504, "timeout"},
	} {
		t.Run("get/"+tc.name, func(t *testing.T) {
			getReply, getErr, rpcTrailer = tc.reply, tc.err, tc.trailer
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/reservations/"+createdID, nil)
			r.Header.Set("Authorization", "Bearer "+readTok)
			gw := httptest.NewRecorder()
			router.Serve(gw, r)
			var p struct {
				Status int
				Code   string
			}
			if gw.Code != tc.wantHTTP || json.Unmarshal(gw.Body.Bytes(), &p) != nil || p.Code != tc.wantCode {
				t.Fatalf("get/%s: got %d %s, want %d %s", tc.name, gw.Code, p.Code, tc.wantHTTP, tc.wantCode)
			}
		})
	}

	for _, tc := range []struct {
		name     string
		reply    *bookingv1.CreateReservationResponse
		err      error
		trailer  metadata.MD
		advance  time.Duration
		wantHTTP int
		wantCode string
	}{
		{"invalid_id", &bookingv1.CreateReservationResponse{Id: new("not-a-uuid")}, nil, nil, 0, 502, "invalid_reply"},
		{"invalid_arg", nil, status.Error(codes.InvalidArgument, "InvalidArgument"), nil, 0, 400, "invalid_request"},
		{"denied", nil, status.Error(codes.PermissionDenied, "PermissionDenied"), nil, 0, 403, "forbidden"},
		{"occupied", nil, status.Error(codes.AlreadyExists, "AlreadyExists"), nil, 0, 409, "conflict"},
		{"mismatch", nil, status.Error(codes.FailedPrecondition, "FailedPrecondition"), nil, 0, 422, "idempotency_payload_mismatch"},
		{"unauth_unexpired", nil, status.Error(codes.Unauthenticated, "Unauthenticated"), nil, 0, 503, "dependency_unavailable"},
		{"unauth_expired", nil, status.Error(codes.Unauthenticated, "Unauthenticated"), nil, time.Minute, 401, "unauthorized"},
		{"unavailable_uncommitted", nil, status.Error(codes.Unavailable, "Unavailable"), metadata.Pairs("write-outcome", "uncommitted"), 0, 503, "dependency_unavailable"},
		{"unavailable_unconfirmed", nil, status.Error(codes.Unavailable, "Unavailable"), nil, 0, 500, "outcome_unknown"},
		{"exhausted_uncommitted", nil, status.Error(codes.ResourceExhausted, "ResourceExhausted"), metadata.Pairs("write-outcome", "uncommitted"), 0, 503, "dependency_unavailable"},
		{"exhausted_unconfirmed", nil, status.Error(codes.ResourceExhausted, "ResourceExhausted"), nil, 0, 500, "outcome_unknown"},
		{"deadline_uncommitted", nil, status.Error(codes.DeadlineExceeded, "DeadlineExceeded"), metadata.Pairs("write-outcome", "uncommitted"), 0, 504, "timeout"},
		{"deadline_unknown", nil, status.Error(codes.DeadlineExceeded, "DeadlineExceeded"), nil, 0, 500, "outcome_unknown"},
		{"internal_unknown", nil, status.Error(codes.Internal, "Internal"), nil, 0, 500, "outcome_unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rpcReply, rpcErr, rpcTrailer = tc.reply, tc.err, tc.trailer
			nowFn = func() time.Time { return time.Now().Add(tc.advance) }
			defer func() { nowFn = time.Now }()
			w := call(fullTok, key, `{"room":"R1"}`)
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

func writeBookingSelfSigned(t *testing.T, certPath, keyPath string) {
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
