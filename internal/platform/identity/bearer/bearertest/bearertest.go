package bearertest

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MicahParks/jwkset"
	"github.com/golang-jwt/jwt/v5"

	identity "example.com/backend/internal/platform/identity/bearer"
)

type Issuer struct {
	URL           string
	Clock         atomic.Int64
	TokenRequests atomic.Int32

	server   *httptest.Server
	roots    *x509.CertPool
	kid      string
	key      *rsa.PrivateKey
	jwksJSON []byte

	mu           sync.Mutex
	certsHandler http.HandlerFunc
	tokenHandler http.HandlerFunc
}

func NewIssuer(t testing.TB) *Issuer {
	t.Helper()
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
	jwksJSON, err := json.Marshal(jwkset.JWKSMarshal{Keys: []jwkset.JWKMarshal{jwk.Marshal()}})
	if err != nil {
		t.Fatal(err)
	}
	iss := &Issuer{
		kid:      "k1",
		key:      priv,
		jwksJSON: jwksJSON,
	}
	iss.Clock.Store(time.Now().Unix())
	iss.server = httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/realms/test/protocol/openid-connect/certs":
			iss.mu.Lock()
			h := iss.certsHandler
			iss.mu.Unlock()
			if h != nil {
				h(w, r)
				return
			}
			_, _ = w.Write(iss.jwksJSON)
		case "/realms/test/protocol/openid-connect/token":
			iss.TokenRequests.Add(1)
			iss.mu.Lock()
			h := iss.tokenHandler
			iss.mu.Unlock()
			if h != nil {
				h(w, r)
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	iss.server.StartTLS()
	iss.URL = iss.server.URL + "/realms/test"
	iss.roots = x509.NewCertPool()
	iss.roots.AddCert(iss.server.Certificate())
	return iss
}

func (i *Issuer) SetCertsHandler(h http.HandlerFunc) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.certsHandler = h
}

func (i *Issuer) SetTokenHandler(h http.HandlerFunc) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.tokenHandler = h
}

func (i *Issuer) SignToken(claims jwt.MapClaims) (string, error) {
	return i.SignTokenWithKID(i.kid, claims)
}

func (i *Issuer) SignTokenWithKID(kid string, claims jwt.MapClaims) (string, error) {
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["typ"] = "at+jwt"
	tok.Header["kid"] = kid
	return tok.SignedString(i.key)
}

func (i *Issuer) Sign(t testing.TB, claims jwt.MapClaims) string {
	t.Helper()
	return i.SignWithKID(t, i.kid, claims)
}

func (i *Issuer) SignWithKID(t testing.TB, kid string, claims jwt.MapClaims) string {
	t.Helper()
	raw, err := i.SignTokenWithKID(kid, claims)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func (i *Issuer) Trust(t testing.TB, overrides ...func(*identity.Config)) *identity.Trust {
	t.Helper()
	cfg := identity.Config{
		Issuer:          i.URL,
		Roots:           i.roots,
		MaxAge:          2 * time.Minute,
		RefreshInterval: time.Minute,
		Timeout:         2 * time.Second,
		MaxBytes:        16 << 10,
		Now:             func() time.Time { return time.Unix(i.Clock.Load(), 0) },
	}
	for _, fn := range overrides {
		fn(&cfg)
	}
	tr, err := identity.NewTrust(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tr.Close)
	return tr
}

func NewTrustServer(t testing.TB, handler http.HandlerFunc, overrides ...func(*identity.Config)) *identity.Trust {
	t.Helper()
	srv := httptest.NewTestServer(t, handler)
	srv.StartTLS()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	cfg := identity.Config{
		Issuer:          srv.URL + "/realms/test",
		Roots:           roots,
		RefreshInterval: time.Minute,
		MaxAge:          time.Hour,
		Timeout:         time.Second,
		MaxBytes:        65536,
	}
	for _, fn := range overrides {
		fn(&cfg)
	}
	tr, err := identity.NewTrust(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tr.Close)
	return tr
}

func AuthenticatedContext(t testing.TB, trust *identity.Trust, profile identity.Profile, scope, rawToken string) context.Context {
	t.Helper()
	middleware, err := identity.Bearer(trust, profile, scope)
	if err != nil {
		t.Fatal(err)
	}
	var got context.Context
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/authenticated", http.NoBody)
	req.Header.Set("Authorization", "Bearer "+rawToken)
	w := httptest.NewRecorder()
	middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Context() //nolint:fatcontext // captures authenticated context once synchronously
		w.WriteHeader(http.StatusOK)
	})).ServeHTTP(w, req)
	if w.Code != http.StatusOK || got == nil {
		t.Fatalf("bearer auth failed with HTTP %d", w.Code)
	}
	return got
}
