package portal_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/MicahParks/jwkset"
	"github.com/golang-jwt/jwt/v5"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/booking/rpc/gen/bookingv1"
	bookingportal "example.com/backend/examples/booking/rpc/portal"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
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

func TestBookingPortalValidation(t *testing.T) {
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
	var (
		tokenStatus int
		tokenBody   string
	)
	oidcSrv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/realms/test/protocol/openid-connect/certs":
			_ = json.MarshalWrite(w, jwkset.JWKSMarshal{Keys: []jwkset.JWKMarshal{jwk.Marshal()}})
		case "/realms/test/protocol/openid-connect/token":
			if err := r.ParseForm(); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if tokenStatus != 0 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tokenStatus)
				_, _ = w.Write([]byte(tokenBody))
				return
			}
			nowSec := time.Now().Unix()
			_ = json.MarshalWrite(w, map[string]any{
				"access_token": sign(jwt.MapClaims{
					"iss": issuerURL, "aud": "booking-rpc", "client_id": "booking-portal", "azp": "booking-portal",
					"sub": "employee", "sid": "s1", "jti": uuid.New().String(),
					"scope": r.PostForm.Get("scope"), "iat": nowSec, "exp": nowSec + 30,
				}),
				"token_type":        "Bearer",
				"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	oidcSrv.StartTLS()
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
	var rpcCalls int
	client := stubBookingClient{
		createFn: func(_ context.Context, _ *bookingv1.CreateReservationRequest, opts ...grpc.CallOption) (*bookingv1.CreateReservationResponse, error) {
			rpcCalls++
			if err := applyTrailer(opts); err != nil {
				return nil, err
			}
			return rpcReply, rpcErr
		},
		getFn: func(_ context.Context, _ *bookingv1.GetReservationRequest, opts ...grpc.CallOption) (*bookingv1.GetReservationResponse, error) {
			rpcCalls++
			if err := applyTrailer(opts); err != nil {
				return nil, err
			}
			return getReply, getErr
		},
	}
	if _, err := bookingportal.Mount(t.Context(), bookingportal.Config{
		Server:     local.Server{ListenOn: "127.0.0.1:8444", TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 5000},
		TLS:        web.TLS{CertFile: certFile, KeyFile: keyFile},
		Profile:    identity.Profile{ClientID: "booking-web", Audience: "booking-portal"},
		TargetName: "missing-target",
	}, trust, ex, client); err == nil {
		t.Fatal("accepted unknown target name in portal.Mount")
	}
	cfg := bookingportal.Config{
		Server:     local.Server{ListenOn: "127.0.0.1:8444", TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 5000},
		TLS:        web.TLS{CertFile: certFile, KeyFile: keyFile},
		Profile:    identity.Profile{ClientID: "booking-web", Audience: "booking-portal"},
		TargetName: "booking",
	}
	for _, timeout := range []int64{500, 650} {
		short := cfg
		short.Server.TimeoutMillis = timeout
		if accepted, err := bookingportal.Mount(t.Context(), short, trust, ex, client); err == nil {
			accepted.Routes.Stop()
			t.Errorf("portal accepted %d ms without time for a reservation write", timeout)
		}
	}
	boundary := cfg
	boundary.Server.TimeoutMillis = 651
	minimal, err := bookingportal.Mount(t.Context(), boundary, trust, ex, client)
	if err != nil {
		t.Fatalf("portal rejected a budget above the write reserve: %v", err)
	}
	minimal.Routes.Stop()
	srv, err := bookingportal.Mount(t.Context(), cfg, trust, ex, client)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Routes.Stop()
	router, err := rest.NewServerless(srv.Routes)
	if err != nil {
		t.Fatal(err)
	}

	nowSec := time.Now().Unix()
	fullTok := sign(jwt.MapClaims{
		"iss": issuerURL, "aud": "booking-portal", "client_id": "booking-web", "azp": "booking-web",
		"sub": "employee", "sid": "s1", "jti": uuid.New().String(),
		"scope": "booking.read booking.write", "iat": nowSec - 5, "exp": nowSec + 120,
	})
	readTok := sign(jwt.MapClaims{
		"iss": issuerURL, "aud": "booking-portal", "client_id": "booking-web", "azp": "booking-web",
		"sub": "employee", "sid": "s1", "jti": uuid.New().String(),
		"scope": "booking.read", "iat": nowSec - 5, "exp": nowSec + 120,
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

	key := `"` + uuid.New().String() + `"`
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

	createdID := uuid.New().String()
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
		var got struct {
			ID   string `json:"id"`
			Room string `json:"room"`
		}
		if getW.Code != http.StatusOK || getW.Header().Get("Cache-Control") != "no-store" ||
			json.Unmarshal(getW.Body.Bytes(), &got) != nil || got.ID != createdID || got.Room != "R1" {
			t.Fatalf("GET Location HTTP %d body=%s", getW.Code, getW.Body.String())
		}
	}
	checkProblem := func(t *testing.T, w *httptest.ResponseRecorder, wantHTTP int, wantCode string) {
		t.Helper()
		var p struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if w.Code != wantHTTP || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Code != wantCode {
			t.Fatalf("got %d %s, want %d %s", w.Code, p.Code, wantHTTP, wantCode)
		}
	}

	for _, tc := range []struct {
		name     string
		reply    *bookingv1.GetReservationResponse
		err      error
		wantHTTP int
		wantCode string
	}{
		{"empty_room", &bookingv1.GetReservationResponse{Id: new(createdID), Room: new("")}, nil, http.StatusBadGateway, "invalid_reply"},
		{"wrong_id", &bookingv1.GetReservationResponse{Id: new(uuid.New().String()), Room: new("R1")}, nil, http.StatusBadGateway, "invalid_reply"},
		{"not_found", nil, status.Error(codes.NotFound, "NotFound"), http.StatusNotFound, "not_found"},
	} {
		t.Run("get/"+tc.name, func(t *testing.T) {
			getReply, getErr, rpcTrailer = tc.reply, tc.err, nil
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/reservations/"+createdID, http.NoBody)
			r.Header.Set("Authorization", "Bearer "+readTok)
			gw := httptest.NewRecorder()
			router.Serve(gw, r)
			checkProblem(t, gw, tc.wantHTTP, tc.wantCode)
		})
	}

	for _, tc := range []struct {
		name     string
		reply    *bookingv1.CreateReservationResponse
		err      error
		trailer  metadata.MD
		wantHTTP int
		wantCode string
	}{
		{"invalid_id", &bookingv1.CreateReservationResponse{Id: new("not-a-uuid")}, nil, nil, http.StatusBadGateway, "invalid_reply"},
		{"occupied", nil, status.Error(codes.AlreadyExists, "AlreadyExists"), nil, http.StatusConflict, "conflict"},
		{"unavailable_uncommitted", nil, status.Error(codes.Unavailable, "Unavailable"), metadata.Pairs("write-outcome", "uncommitted"), http.StatusServiceUnavailable, "dependency_unavailable"},
		{"unavailable_without_trailer", nil, status.Error(codes.Unavailable, "Unavailable"), nil, http.StatusInternalServerError, "outcome_unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rpcReply, rpcErr, rpcTrailer = tc.reply, tc.err, tc.trailer
			checkProblem(t, call(fullTok, key, `{"room":"R1"}`), tc.wantHTTP, tc.wantCode)
		})
	}

	for _, tc := range []struct {
		name      string
		idpStatus int
		idpBody   string
		wantHTTP  int
		wantCode  string
	}{
		{"unavailable", http.StatusServiceUnavailable, `{"error":"temporarily_unavailable"}`, http.StatusServiceUnavailable, "dependency_unavailable"},
		{"denied", http.StatusBadRequest, `{"error":"access_denied"}`, http.StatusForbidden, "forbidden"},
		{"invalid_reply", http.StatusOK, `{"access_token":"not-a-jwt","token_type":"Bearer","issued_token_type":"urn:ietf:params:oauth:token-type:access_token"}`, http.StatusBadGateway, "invalid_reply"},
	} {
		t.Run("exchange/"+tc.name, func(t *testing.T) {
			tokenStatus, tokenBody = tc.idpStatus, tc.idpBody
			defer func() { tokenStatus, tokenBody = 0, "" }()
			beforeCalls := rpcCalls
			checkProblem(t, call(fullTok, key, `{"room":"R1"}`), tc.wantHTTP, tc.wantCode)
			getReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/reservations/"+createdID, http.NoBody)
			getReq.Header.Set("Authorization", "Bearer "+readTok)
			gw := httptest.NewRecorder()
			router.Serve(gw, getReq)
			checkProblem(t, gw, tc.wantHTTP, tc.wantCode)
			if rpcCalls != beforeCalls {
				t.Fatalf("failed token exchange still invoked RPC %d times", rpcCalls-beforeCalls)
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
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), 0o600); err != nil {
		t.Fatal(err)
	}
}
