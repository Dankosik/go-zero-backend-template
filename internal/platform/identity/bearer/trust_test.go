package identity_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"golang.org/x/net/dns/dnsmessage"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/tlsroots"
)

func TestTrustRejectsIncompleteSettings(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	baseCfg := identity.Config{
		Issuer:          iss.URL,
		Roots:           iss.Roots(),
		MaxAge:          2 * time.Minute,
		RefreshInterval: time.Minute,
		Timeout:         2 * time.Second,
		MaxBytes:        4096,
		Now:             func() time.Time { return time.Unix(iss.Clock.Load(), 0) },
	}
	edge := baseCfg
	edge.ClockSkew = 2 * time.Minute
	edge.MaxAge = edge.RefreshInterval
	atLimit, err := identity.NewTrust(edge)
	if err != nil {
		t.Fatalf("valid trust limits rejected: %v", err)
	}
	atLimit.Close()
	for _, issuer := range []string{
		"", "http://host/oidc", "https://host/tenant/",
		"https://host:99999/oidc", "https://host:09443/oidc", "https://127.0.0.1:09443/oidc",
		"https://0.0.0.0:9443/oidc", "https://[::]:9443/oidc",
		"https://[::ffff:127.0.0.1]:9443/oidc", "https://224.0.0.1:9443/oidc",
		"https://[0:0::1]:9443/oidc", "https://HOST.test/oidc",
		"https://a,b/oidc", "https://bad_host/oidc", "https://-bad/oidc",
		"https://host/a/../b", "https://host/oidc?override",
		"https://host/oidc#fragment", "https://user@host/oidc", "https://host/oidc%2Fadmin",
		"https://*/oidc", "https://host/*",
	} {
		cfg := baseCfg
		cfg.Issuer = issuer
		if trust, err := identity.NewTrust(cfg); err == nil || !errors.Is(err, identity.ErrConfig) || errors.Is(err, identity.ErrUnavailable) {
			if trust != nil {
				trust.Close()
			}
			t.Errorf("issuer %q: got (%v, %v), want nil and ErrConfig", issuer, trust, err)
		}
	}
	for _, issuer := range []string{
		"https://auth.example.com",
		"https://tenant.auth0.com/",
		"https://auth.example.com/tenant/v2",
		"https://127.0.0.1:9443/oidc",
		"https://[::1]:9443/v2",
	} {
		cfg := baseCfg
		cfg.Issuer = issuer
		trust, err := identity.NewTrust(cfg)
		if err != nil {
			t.Errorf("valid issuer %q rejected: %v", issuer, err)
			continue
		}
		trust.Close()
	}
	for _, change := range []func(*identity.Config){
		func(c *identity.Config) { c.Roots = nil },
		func(c *identity.Config) { c.Roots = x509.NewCertPool() },
		func(c *identity.Config) { c.JWKSURL = "http://auth.example.com/jwks" },
		func(c *identity.Config) { c.JWKSURL = "https://auth.example.com/jwks?x=1" },
		func(c *identity.Config) { c.ClockSkew = -time.Second },
		func(c *identity.Config) { c.ClockSkew = 2*time.Minute + time.Second },
		func(c *identity.Config) { c.AllowedAlgs = []string{"none"} },
		func(c *identity.Config) { c.AllowedAlgs = []string{"HS256"} },
		func(c *identity.Config) { c.AllowedAlgs = []string{"RS256", "RS256"} },
		func(c *identity.Config) { c.MaxAge = c.RefreshInterval - 1 },
		func(c *identity.Config) { c.RefreshInterval = 0 },
		func(c *identity.Config) { c.Timeout = 0 },
		func(c *identity.Config) { c.MaxBytes = 0 },
	} {
		cfg := baseCfg
		change(&cfg)
		if trust, err := identity.NewTrust(cfg); err == nil || !errors.Is(err, identity.ErrConfig) || errors.Is(err, identity.ErrUnavailable) {
			if trust != nil {
				trust.Close()
			}
			t.Errorf("incomplete trust settings: got (%v, %v), want nil and ErrConfig", trust, err)
		}
	}
	for _, p := range []identity.Profile{{Audience: "api"}, {ClientID: "web"}, {ClientID: " ", Audience: "api"}} {
		if err := p.Validate(); !errors.Is(err, identity.ErrConfig) {
			t.Errorf("incomplete profile %+v = %v, want ErrConfig", p, err)
		}
	}
	for _, p := range []identity.DelegatedProfile{{Audience: "invitations"}, {DelegatorClientID: "portal"}, {DelegatorClientID: " ", Audience: "invitations"}} {
		if err := p.Validate(); !errors.Is(err, identity.ErrConfig) {
			t.Errorf("incomplete delegated profile %+v = %v, want ErrConfig", p, err)
		}
	}
	if iss.JWKSRequests.Load() != 0 {
		t.Fatal("setup contacted provider")
	}
}

func TestDiscoveryArbitraryIssuerPathsAndJWKSOverride(t *testing.T) {
	t.Parallel()
	for _, basePath := range []string{"", "/", "/tenant/v2"} {
		t.Run("path_"+basePath, func(t *testing.T) {
			t.Parallel()
			iss := bearertest.NewIssuerAt(t, basePath)
			trust := iss.Trust(t)
			ep, err := trust.Endpoints(t.Context())
			if err != nil {
				t.Fatalf("Endpoints(%q) failed: %v", basePath, err)
			}
			if ep.JWKSURL != iss.JWKSURL || ep.TokenURL != iss.TokenURL || ep.EndSessionURL != iss.EndSessionURL || ep.AuthURL == "" {
				t.Fatalf("unexpected discovered endpoints for %q: %+v", basePath, ep)
			}
			access, err := trust.Access(t.Context(), iss.Sign(t, iss.Claims("at+jwt")), identity.Profile{ClientID: "web", Audience: "api"})
			if err != nil || access.Issuer != iss.URL || access.Subject != "user" {
				t.Fatalf("Access(%q) = (%+v, %v)", basePath, access, err)
			}
		})
	}

	t.Run("jwks_url_override_skips_discovery", func(t *testing.T) {
		t.Parallel()
		iss := bearertest.NewIssuer(t)
		var discoveryHits atomic.Int32
		iss.SetDiscoveryHandler(func(w http.ResponseWriter, _ *http.Request) {
			discoveryHits.Add(1)
			w.WriteHeader(http.StatusNotFound)
		})
		trust := iss.Trust(t, func(c *identity.Config) {
			c.JWKSURL = iss.JWKSURL
		})
		access, err := trust.Access(t.Context(), iss.Sign(t, iss.Claims("at+jwt")), identity.Profile{ClientID: "web", Audience: "api"})
		if err != nil || access.Subject != "user" {
			t.Fatalf("Access with JWKSURL override = (%+v, %v)", access, err)
		}
		if discoveryHits.Load() != 0 {
			t.Fatalf("JWKSURL override still hit discovery %d times", discoveryHits.Load())
		}
	})
}

func TestDiscoveryStillValidatesRevocationMetadata(t *testing.T) {
	t.Parallel()
	iss := bearertest.NewIssuer(t)
	trust := iss.Trust(t)
	iss.SetDiscoveryHandler(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.MarshalWrite(w, map[string]string{
			"issuer":              iss.URL,
			"jwks_uri":            iss.JWKSURL,
			"revocation_endpoint": "http://issuer.example/revoke",
		}); err != nil {
			w.WriteHeader(http.StatusInternalServerError)
		}
	})
	if ep, err := trust.Endpoints(t.Context()); !errors.Is(err, identity.ErrUnavailable) || ep != (identity.Endpoints{}) {
		t.Fatalf("Endpoints with invalid revocation metadata = (%+v, %v), want no endpoints and ErrUnavailable", ep, err)
	}
	iss.SetDiscoveryHandler(nil)
	if ep, err := trust.Endpoints(t.Context()); err != nil || ep.JWKSURL != iss.JWKSURL {
		t.Fatalf("Endpoints after corrected discovery = (%+v, %v), want working JWKS URL", ep, err)
	}
}

func TestKeyRotationReplacesWarmSnapshots(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	trust := iss.Trust(t)
	k1, k2 := bearertest.NewRSAKey(t, "first"), bearertest.NewRSAKey(t, "second")
	p := identity.Profile{ClientID: "web", Audience: "api"}
	dp := identity.DelegatedProfile{DelegatorClientID: "portal", Audience: "rpc"}

	check := func(k bearertest.Key, want error) {
		t.Helper()
		ctx := t.Context()
		access, accessErr := trust.Access(ctx, k.Sign(t, "at+jwt", iss.Claims("at+jwt")), p)
		dc := iss.Claims("at+jwt")
		dc["aud"], dc["client_id"], dc["azp"] = "rpc", "portal", "portal"
		delegated, delErr := trust.DelegatedAccess(ctx, k.Sign(t, "at+jwt", dc), dp)
		principal, idErr := trust.VerifyLoginID(ctx, k.Sign(t, "JWT", iss.Claims("JWT")), identity.IDBinding{
			ClientID: "web", Nonce: "nonce",
		})
		for name, err := range map[string]error{"access": accessErr, "delegated": delErr, "login ID": idErr} {
			if !errors.Is(err, want) {
				t.Fatalf("%s %s = %v, want %v", name, k.Public.KeyID, err, want)
			}
		}
		if want == nil && (access.Subject != delegated.Subject || access.SID != delegated.SID ||
			access.Subject != principal.Subject || access.SID != principal.SID || access.Issuer != principal.Issuer ||
			access.Issuer != iss.URL || !access.HasScope("read") || access.HasScope("rea")) {
			t.Fatal("profiles disagree on verified identity or scope")
		}
	}
	iss.PublishKeys(k1.Public)
	check(k1, nil)
	check(k2, identity.ErrInvalid)
	iss.PublishKeys(k1.Public, k2.Public)
	iss.Clock.Add(60)
	check(k2, nil)
	check(k1, nil)
	iss.PublishKeys(k2.Public)
	iss.Clock.Add(60)
	check(k1, identity.ErrInvalid)
	check(k2, nil)
	if got := iss.JWKSRequests.Load(); got != 3 {
		t.Fatalf("got %d JWKS requests, want three shared snapshots", got)
	}
}

func TestReadyAtRefreshBoundary(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	var ticking atomic.Bool
	trust := iss.Trust(t, func(c *identity.Config) {
		c.MaxAge = time.Minute
		c.RefreshInterval = time.Minute
		c.Now = func() time.Time {
			if ticking.Load() {
				return time.Unix(iss.Clock.Add(1), 0)
			}
			return time.Unix(iss.Clock.Load(), 0)
		}
	})
	if err := trust.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	iss.Clock.Add(58)
	ticking.Store(true)
	for range 2 {
		if err := trust.Ready(t.Context()); err != nil {
			t.Fatalf("healthy issuer became unavailable at refresh boundary: %v", err)
		}
	}
	if got := iss.JWKSRequests.Load(); got != 2 {
		t.Fatalf("JWKS requests = %d, want initial fetch and one refresh", got)
	}
}

func TestKeyOutageHasBoundedTrustAndColdRecovery(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	iss.SetCertsHandler(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	trust := iss.Trust(t)
	k := bearertest.NewRSAKey(t, "known")
	raw := k.Sign(t, "at+jwt", iss.Claims("at+jwt"))
	p := identity.Profile{ClientID: "web", Audience: "api"}
	check := func(want error) {
		t.Helper()
		_, err := trust.Access(t.Context(), raw, p)
		if !errors.Is(err, want) {
			t.Fatalf("Access = %v, want %v", err, want)
		}
	}
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("cold readiness = %v", err)
	}
	check(identity.ErrRefreshLimited)
	iss.PublishKeys(k.Public)
	iss.Clock.Add(60)
	check(nil)
	iss.PublishKeys()
	iss.Clock.Add(60)
	check(nil)
	missing, err := k.SignRaw(k.Alg, "unknown", map[jose.HeaderKey]any{jose.HeaderType: "at+jwt"}, iss.Claims("at+jwt"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := trust.Access(t.Context(), missing, p); !errors.Is(err, identity.ErrRefreshLimited) {
		t.Fatalf("unconfirmed absence = %v", err)
	}
	iss.SetCertsHandler(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("{")) })
	iss.Clock.Add(59)
	check(nil)
	iss.Clock.Add(1)
	if _, err := trust.Access(t.Context(), missing, p); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("failed refresh = %v", err)
	}
	check(identity.ErrRefreshLimited)
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrRefreshLimited) {
		t.Fatalf("expired readiness = %v", err)
	}
	iss.PublishKeys(k.Public)
	iss.Clock.Add(60)
	check(nil)
	if _, err := trust.Access(t.Context(), missing, p); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("confirmed absence = %v", err)
	}
}

func TestJWKSRequiresUsableSigningKeys(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	trust := iss.Trust(t, func(c *identity.Config) {
		c.AllowedAlgs = []string{"RS256"}
	})
	goodKey := bearertest.NewRSAKey(t, "signing")
	goodBytes, err := json.Marshal(goodKey.Public)
	if err != nil {
		t.Fatal(err)
	}
	cloneMap := func(overrides map[string]any) map[string]any {
		var m map[string]any
		if err := json.Unmarshal(goodBytes, &m); err != nil {
			t.Fatal(err)
		}
		maps.Copy(m, overrides)
		return m
	}

	weakPrivate, err := rsa.GenerateKey(rand.Reader, 1024)
	if err != nil {
		t.Fatal(err)
	}
	weakBytes, err := json.Marshal(jose.JSONWebKey{Key: &weakPrivate.PublicKey, KeyID: "rsa1024", Algorithm: "RS256", Use: "sig"})
	if err != nil {
		t.Fatal(err)
	}
	var weakRSA map[string]any
	if err := json.Unmarshal(weakBytes, &weakRSA); err != nil {
		t.Fatal(err)
	}

	good := cloneMap(nil)
	enc := cloneMap(map[string]any{"use": "enc", "kid": "encryption"})
	rs512 := cloneMap(map[string]any{"alg": "RS512", "kid": "rs512"})
	invalid := cloneMap(map[string]any{"n": "invalid"})
	withPrivateD := cloneMap(map[string]any{"kid": "private-d", "d": "AQAB"})
	withSymmetricK := cloneMap(map[string]any{"kid": "sym-k", "kty": "oct", "alg": "HS256", "k": "c2VjcmV0"})
	withX5U := cloneMap(map[string]any{"kid": "x5u", "x5u": "https://untrusted.example.test/cert.pem"})
	keyOpsSign := cloneMap(map[string]any{"kid": "ops-sign", "key_ops": []string{"sign"}})
	keyOpsVerifyAndSign := cloneMap(map[string]any{"kid": "ops-verify-sign", "key_ops": []string{"verify", "sign"}})

	publish := func(keys ...map[string]any) {
		body, err := json.Marshal(map[string]any{"keys": keys})
		if err != nil {
			t.Fatal(err)
		}
		iss.PublishRawJWKS(body)
	}

	for _, set := range [][]map[string]any{
		{},
		{enc},
		{rs512},
		{invalid},
		{good, good},
		{weakRSA},
		{good, weakRSA},
		{withPrivateD},
		{good, withPrivateD},
		{withSymmetricK},
		{good, withSymmetricK},
		{withX5U},
		{good, withX5U},
		{keyOpsSign},
		{good, keyOpsSign},
		{keyOpsVerifyAndSign},
	} {
		publish(set...)
		iss.Clock.Add(60)
		if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
			t.Fatalf("unusable set = %v", err)
		}
	}
	verifyOnly := cloneMap(map[string]any{"key_ops": []string{"verify"}})
	publish(enc, verifyOnly)
	iss.Clock.Add(60)
	if err := trust.Ready(t.Context()); err != nil {
		t.Fatalf("mixed set with verify key_ops = %v", err)
	}
}

func TestJWKSRejectsRedirectAndOversizeBody(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	trust := iss.Trust(t, func(c *identity.Config) { c.MaxBytes = 4096 })
	iss.SetCertsHandler(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, iss.URL+"/another", http.StatusTemporaryRedirect)
	})
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) || iss.JWKSRequests.Load() != 1 {
		t.Fatalf("redirect = %v, requests = %d", err, iss.JWKSRequests.Load())
	}
	key := bearertest.NewRSAKey(t, "signing")
	iss.SetCertsHandler(func(w http.ResponseWriter, _ *http.Request) {
		_ = http.NewResponseController(w).Flush()
		_ = json.MarshalWrite(w, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{key.Public}})
		_, _ = w.Write([]byte(strings.Repeat(" ", 4096)))
	})
	iss.Clock.Add(60)
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("oversize body = %v", err)
	}
}

func TestTrustRejectsOversizeHeadersWithoutWaitingForBody(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	release := make(chan struct{})
	defer close(release)
	iss.SetCertsHandler(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1048576")
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
		case <-release:
		}
	})
	trust := iss.Trust(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := trust.Ready(ctx); !errors.Is(err, identity.ErrUnavailable) || ctx.Err() != nil || iss.JWKSRequests.Load() != 1 {
		t.Fatalf("oversized JWKS response = %v, caller = %v", err, ctx.Err())
	}
}

func TestTrustBoundsDiscoveryAndJWKSResponses(t *testing.T) {
	const limit = 1024
	iss := bearertest.NewIssuer(t)
	key := bearertest.NewRSAKey(t, "signing")
	jwks, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{key.Public}})
	if err != nil {
		t.Fatal(err)
	}
	discovery, err := json.Marshal(map[string]string{"issuer": iss.URL, "jwks_uri": iss.JWKSURL})
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name       string
		body       []byte
		setHandler func(http.HandlerFunc)
		check      func(*identity.Trust, context.Context) error
	}{
		{
			name: "discovery", body: discovery, setHandler: iss.SetDiscoveryHandler,
			check: func(trust *identity.Trust, ctx context.Context) error {
				_, err := trust.Endpoints(ctx)
				return err
			},
		},
		{name: "jwks", body: jwks, setHandler: iss.SetCertsHandler, check: (*identity.Trust).Ready},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Cleanup(func() { tt.setHandler(nil) })
			for _, edge := range []struct {
				name  string
				size  int
				flush bool
				want  error
			}{
				{name: "at_limit", size: limit, flush: true},
				{name: "at_limit_with_length", size: limit},
				{name: "one_over_limit_streamed", size: limit + 1, flush: true, want: identity.ErrUnavailable},
				{name: "one_over_limit_with_length", size: limit + 1, want: identity.ErrUnavailable},
			} {
				t.Run(edge.name, func(t *testing.T) {
					body := string(tt.body) + strings.Repeat(" ", edge.size-len(tt.body))
					tt.setHandler(func(w http.ResponseWriter, _ *http.Request) {
						w.Header().Set("Content-Type", "application/json")
						if edge.flush {
							_ = http.NewResponseController(w).Flush()
						}
						_, _ = w.Write([]byte(body))
					})
					trust := iss.Trust(t, func(c *identity.Config) { c.MaxBytes = limit })
					if err := tt.check(trust, t.Context()); !errors.Is(err, edge.want) {
						t.Fatalf("trust check on %d bytes = %v, want %v", edge.size, err, edge.want)
					}
				})
			}
		})
	}
}

func TestTrustFreezesTheConfiguredRoots(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	key := bearertest.NewRSAKey(t, "key")
	iss.PublishKeys(key.Public)
	rsaPriv, ok := key.Private.(*rsa.PrivateKey)
	if !ok {
		t.Fatal("expected RSA private key")
	}
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &rsaPriv.PublicKey, rsaPriv)
	if err != nil {
		t.Fatal(err)
	}
	unrelated, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(unrelated)
	trust := iss.Trust(t, func(c *identity.Config) { c.Roots = roots })
	roots.AddCert(iss.Certificate())
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("untrusted source = %v", err)
	}
	if resp, err := trust.Client(time.Second).Get(iss.JWKSURL); err == nil {
		resp.Body.Close()
		t.Fatal("client accepted trust added after setup")
	}
	if iss.JWKSRequests.Load() != 0 {
		t.Fatal("untrusted provider received an HTTP request")
	}
	if err := iss.Trust(t).Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentMissesShareOneBoundedFetch(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	trust := iss.Trust(t)
	key := bearertest.NewRSAKey(t, "known")
	iss.PublishKeys(key.Public)
	if err := trust.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	key.Public.KeyID = "new"
	token := key.Sign(t, "at+jwt", iss.Claims("at+jwt"))
	p := identity.Profile{ClientID: "web", Audience: "api"}
	var workers sync.WaitGroup
	defer workers.Wait()
	started, release := make(chan struct{}, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	iss.SetCertsHandler(func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_ = json.MarshalWrite(w, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{key.Public}})
	})
	iss.Clock.Add(60)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := make(chan error, 1)
	workers.Go(func() {
		_, err := trust.Access(ctx, token, p)
		first <- err
	})
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("refresh never started")
	}
	probeCtx, stopProbe := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer stopProbe()
	if _, err := trust.Access(probeCtx, token, p); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("concurrent waiter did not block on in-flight refresh: %v", err)
	}
	const n = 32
	results := make(chan error, n)
	var ready sync.WaitGroup
	ready.Add(n)
	for range n {
		workers.Go(func() {
			ready.Done()
			_, err := trust.Access(t.Context(), token, p)
			results <- err
		})
	}
	ready.Wait()
	cancel()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled caller = %v, want context.Canceled", err)
	}
	unblock()
	workers.Wait()
	for range n {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if iss.JWKSRequests.Load() != 2 {
		t.Fatalf("requests = %d", iss.JWKSRequests.Load())
	}
}

func TestClientPreservesRequestCancellation(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	trust := iss.Trust(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	requestReturned := make(chan struct{})
	iss.SetCertsHandler(func(http.ResponseWriter, *http.Request) {
		cancel()
		<-requestReturned
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, iss.JWKSURL, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := trust.Client(2 * time.Second).Do(req)
	close(requestReturned)
	if resp != nil {
		resp.Body.Close()
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("request cancellation: %v", err)
	}
	iss.PublishKeys(iss.Key.Public)
	if err := trust.Ready(t.Context()); err != nil {
		t.Fatalf("request cancellation affected trust: %v", err)
	}
}

func TestShutdownAndTimeoutCancelProviderRequest(t *testing.T) {
	for _, stop := range []bool{false, true} {
		iss := bearertest.NewIssuer(t)
		timeout := 2 * time.Second
		if !stop {
			timeout = 200 * time.Millisecond
		}
		trust := iss.Trust(t, func(c *identity.Config) { c.Timeout = timeout })
		started, ended := make(chan struct{}), make(chan struct{})
		iss.SetCertsHandler(func(w http.ResponseWriter, r *http.Request) {
			_ = http.NewResponseController(w).Flush()
			close(started)
			<-r.Context().Done()
			close(ended)
		})
		result := make(chan error, 1)
		go func() { result <- trust.Ready(t.Context()) }()
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("provider never contacted")
		}
		if stop {
			trust.Close()
		}
		select {
		case <-ended:
		case <-time.After(time.Second):
			t.Fatal("provider request did not stop")
		}
		if err := <-result; !errors.Is(err, identity.ErrUnavailable) {
			t.Fatalf("unavailable keys = %v", err)
		}
		trust.Close()
		iss.Clock.Add(60)
		if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) || iss.JWKSRequests.Load() != 1 {
			t.Fatalf("closed trust = %v, requests = %d", err, iss.JWKSRequests.Load())
		}
	}
}

func TestZeroTrustFailsClosed(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	srv.Start()

	var zero identity.Trust
	profile := identity.Profile{ClientID: "web", Audience: "api"}
	for _, tc := range []struct {
		name  string
		trust *identity.Trust
	}{
		{"zero", &zero},
		{"nil", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if resp, err := tc.trust.Client(time.Second).Get(srv.URL); !errors.Is(err, identity.ErrUnavailable) || hits.Load() != 0 {
				if resp != nil {
					_ = resp.Body.Close()
				}
				t.Fatalf("Client() did not fail closed: err=%v hits=%d", err, hits.Load())
			}
			tc.trust.Close()
			if tc.trust.Issuer() != "" {
				t.Fatal("uninitialized Trust returned non-empty issuer")
			}
			if _, err := tc.trust.Endpoints(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
				t.Fatalf("Endpoints() = %v, want ErrUnavailable", err)
			}
			if err := tc.trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
				t.Fatalf("Ready() = %v, want ErrUnavailable", err)
			}
			if _, err := tc.trust.Access(t.Context(), "a.b.c", profile); !errors.Is(err, identity.ErrUnavailable) {
				t.Fatalf("Access() = %v, want ErrUnavailable", err)
			}
			if _, err := tc.trust.DelegatedAccess(t.Context(), "a.b.c", identity.DelegatedProfile{DelegatorClientID: "portal", Audience: "invitations"}); !errors.Is(err, identity.ErrUnavailable) {
				t.Fatalf("DelegatedAccess() = %v, want ErrUnavailable", err)
			}
		})
	}

	iss := bearertest.NewIssuer(t)
	trust := iss.Trust(t)
	clientBeforeClose := trust.Client(0)
	if _, mutable := clientBeforeClose.Transport.(*http.Transport); mutable {
		t.Fatal("Trust.Client() exposed mutable *http.Transport")
	}
	if clientBeforeClose.Timeout != 0 {
		t.Fatalf("Trust.Client(0).Timeout = %v, want 0", clientBeforeClose.Timeout)
	}
	if c := trust.Client(2 * time.Second); c.Timeout != 2*time.Second {
		t.Fatalf("Trust.Client(2s).Timeout = %v, want 2s", c.Timeout)
	}
	trust.Close()
	for name, client := range map[string]*http.Client{"existing": clientBeforeClose, "fresh": trust.Client(time.Second)} {
		if resp, err := client.Get(iss.JWKSURL); !errors.Is(err, identity.ErrUnavailable) {
			if resp != nil {
				_ = resp.Body.Close()
			}
			t.Fatalf("%s Client() after Close() = %v, want ErrUnavailable", name, err)
		}
	}
	if iss.JWKSRequests.Load() != 0 {
		t.Fatalf("closed trust client made %d outbound requests", iss.JWKSRequests.Load())
	}
}

func TestTrustRequiresTLS13(t *testing.T) {
	key := bearertest.NewRSAKey(t, "k")
	var hits atomic.Int32
	srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_ = json.MarshalWrite(w, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{key.Public}})
	}))
	srv.TLS = &tls.Config{MaxVersion: tls.VersionTLS12}
	srv.StartTLS()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	trust, err := identity.NewTrust(identity.Config{
		Issuer: srv.URL + "/oidc", Roots: roots,
		MaxAge: 2 * time.Minute, RefreshInterval: time.Minute, Timeout: time.Second, MaxBytes: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("Ready() on TLS 1.2 = %v, want ErrUnavailable", err)
	}
	if resp, err := trust.Client(time.Second).Get(trust.Issuer() + "/jwks"); err == nil {
		_ = resp.Body.Close()
		t.Fatal("Client() accepted TLS 1.2")
	}
	if hits.Load() != 0 {
		t.Fatalf("TLS 1.2 server received %d requests", hits.Load())
	}
}

func TestOpenTrustDistinguishesConfigFromProviderOutageAndSupportsSystemCA(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	iss.SetCertsHandler(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	dir := t.TempDir()
	const canary = "identityTrustCanaryPath881"
	caFile := filepath.Join(dir, "issuer.crt")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: iss.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	badPEM := filepath.Join(dir, "bad_"+canary+".crt")
	if err := os.WriteFile(badPEM, []byte("not pem "+canary), 0o600); err != nil {
		t.Fatal(err)
	}

	valid := identity.TrustSource{Issuer: iss.URL, CAFile: caFile, ClockSkewMillis: 120_000}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid TrustSource failed Validate: %v", err)
	}
	if err := (identity.TrustSource{Issuer: iss.URL, CAFile: filepath.Join(dir, "unmounted.crt")}).Validate(); err != nil {
		t.Fatalf("TrustSource.Validate touched disk for unmounted path: %v", err)
	}
	sysSrc := identity.TrustSource{Issuer: "https://auth.example.com/tenant/v2", CAFile: "system"}
	if err := sysSrc.Validate(); err != nil {
		t.Fatalf("system CA TrustSource failed Validate: %v", err)
	}
	sysTrust, err := identity.OpenTrust(sysSrc)
	if err != nil {
		t.Fatalf("OpenTrust(CAFile: system) failed: %v", err)
	}
	sysTrust.Close()

	for name, src := range map[string]identity.TrustSource{
		"http_issuer":      {Issuer: "http://127.0.0.1:9443/oidc", CAFile: caFile},
		"empty_ca":         {Issuer: iss.URL, CAFile: ""},
		"blank_ca":         {Issuer: iss.URL, CAFile: "   "},
		"padded_system_ca": {Issuer: iss.URL, CAFile: " system "},
		"bad_clock_skew":   {Issuer: iss.URL, CAFile: caFile, ClockSkewMillis: (3 * time.Minute).Milliseconds()},
	} {
		t.Run("validate_"+name, func(t *testing.T) {
			if err := src.Validate(); !errors.Is(err, identity.ErrConfig) || errors.Is(err, identity.ErrUnavailable) {
				t.Fatalf("TrustSource(%s).Validate() = %v, want ErrConfig", name, err)
			}
		})
	}

	for name, src := range map[string]identity.TrustSource{
		"missing_ca":     {Issuer: iss.URL, CAFile: filepath.Join(dir, "missing_"+canary)},
		"directory_ca":   {Issuer: iss.URL, CAFile: dir},
		"invalid_ca_pem": {Issuer: iss.URL, CAFile: badPEM},
	} {
		t.Run("config_"+name, func(t *testing.T) {
			trust, err := identity.OpenTrust(src)
			if trust != nil || !errors.Is(err, identity.ErrConfig) || errors.Is(err, identity.ErrUnavailable) {
				if trust != nil {
					trust.Close()
				}
				t.Fatalf("OpenTrust(%s) = (%v, %v), want nil and ErrConfig", name, trust, err)
			}
			if errors.Is(err, tlsroots.ErrInvalid) || errors.Is(err, tlsroots.ErrRead) || errors.Is(err, tlsroots.ErrNotRegular) {
				t.Fatalf("OpenTrust(%s) leaked tlsroots sentinel: %v", name, err)
			}
			if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), dir) {
				t.Fatalf("OpenTrust(%s) disclosed path or content: %q", name, err.Error())
			}
		})
	}
	if iss.JWKSRequests.Load() != 0 {
		t.Fatal("invalid OpenTrust contacted provider")
	}

	trust, err := identity.OpenTrust(valid)
	if err != nil {
		t.Fatalf("OpenTrust during outage failed: %v", err)
	}
	defer trust.Close()
	if got := trust.ClockSkew(); got != 2*time.Minute {
		t.Fatalf("configured clock skew = %v, want 2m", got)
	}
	if iss.JWKSRequests.Load() != 0 {
		t.Fatal("OpenTrust contacted provider before Ready")
	}
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) || errors.Is(err, identity.ErrConfig) {
		t.Fatalf("Ready during 503 outage = %v, want ErrUnavailable", err)
	}

	key := bearertest.NewRSAKey(t, "k1")
	iss.PublishKeys(key.Public)
	healthy, err := identity.OpenTrust(valid)
	if err != nil {
		t.Fatalf("OpenTrust failed: %v", err)
	}
	defer healthy.Close()
	access, err := healthy.Access(t.Context(), key.Sign(t, "at+jwt", iss.Claims("at+jwt")), identity.Profile{ClientID: "web", Audience: "api"})
	if err != nil || access.Subject != "user" || !access.HasScope("read") {
		t.Fatalf("Access = (%+v, %v)", access, err)
	}
}

func TestTrustSourceReportsSigningAlgorithmConfigErrors(t *testing.T) {
	const canary = "unexpected-algorithm-config-secret"
	src := identity.TrustSource{
		Issuer:      "https://auth.example.com",
		CAFile:      "system",
		AllowedAlgs: []string{"RS256", "ES256"},
	}
	if err := src.Validate(); err != nil {
		t.Fatalf("valid signing algorithm configuration rejected: %v", err)
	}
	for _, tc := range []struct {
		name        string
		allowedAlgs []string
		wantMessage string
	}{
		{"duplicate", []string{"RS256", "RS256"}, "duplicate identity signing algorithm"},
		{"forbidden", []string{canary}, "not an allowed asymmetric algorithm"},
		{"first_error", []string{"RS256", "RS256", canary}, "duplicate identity signing algorithm"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := src
			cfg.AllowedAlgs = tc.allowedAlgs
			err := cfg.Validate()
			if !errors.Is(err, identity.ErrConfig) || !strings.Contains(err.Error(), tc.wantMessage) {
				t.Fatalf("Validate() = %v, want ErrConfig with %q", err, tc.wantMessage)
			}
			if strings.Contains(err.Error(), canary) {
				t.Fatalf("Validate() disclosed the invalid algorithm value: %v", err)
			}
		})
	}
}

func startLocalDNS(t *testing.T, host string) {
	t.Helper()
	socket, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	oldResolver := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, socket.LocalAddr().String())
		},
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var buf [1500]byte
		for {
			n, caller, readErr := socket.ReadFrom(buf[:])
			if readErr != nil {
				return
			}
			var msg dnsmessage.Message
			if err := msg.Unpack(buf[:n]); err != nil || len(msg.Questions) != 1 {
				continue
			}
			q := msg.Questions[0]
			msg.Response, msg.Authoritative, msg.Additionals = true, true, nil
			switch {
			case q.Name.String() == host+"." && q.Type == dnsmessage.TypeA:
				msg.Answers = []dnsmessage.Resource{{
					Header: dnsmessage.ResourceHeader{Name: q.Name, Class: q.Class, TTL: 1},
					Body:   &dnsmessage.AResource{A: [4]byte{127, 0, 0, 1}},
				}}
			case q.Name.String() == host+"." && q.Type == dnsmessage.TypeAAAA:
				msg.RCode = dnsmessage.RCodeSuccess
			default:
				msg.RCode = dnsmessage.RCodeNameError
			}
			if reply, packErr := msg.Pack(); packErr == nil {
				_, _ = socket.WriteTo(reply, caller)
			}
		}
	}()
	t.Cleanup(func() {
		net.DefaultResolver = oldResolver
		_ = socket.Close()
		<-done
	})
}

func TestTrustIgnoresAmbientProxy(t *testing.T) {
	if os.Getenv("TEST_IDENTITY_NO_PROXY") == "" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestTrustIgnoresAmbientProxy$")
		cmd.Env = append(os.Environ(), "TEST_IDENTITY_NO_PROXY=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("proxy subprocess: %v\n%s", err, out)
		}
		return
	}

	const host = "idp.proxy.test"
	startLocalDNS(t, host)

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		DNSNames:              []string{host},
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)

	key := bearertest.NewRSAKey(t, "k1")
	var issuerURL string
	var issuerHits atomic.Int32
	srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		issuerHits.Add(1)
		switch r.URL.RequestURI() {
		case "/oidc/.well-known/openid-configuration":
			_ = json.MarshalWrite(w, map[string]any{
				"issuer":   issuerURL,
				"jwks_uri": issuerURL + "/jwks",
			})
		case "/oidc/jwks":
			_ = json.MarshalWrite(w, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{key.Public}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}},
		MinVersion:   tls.VersionTLS13,
	}
	srv.StartTLS()

	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	issuerHost := net.JoinHostPort(host, port)
	issuerURL = "https://" + issuerHost + "/oidc"

	var proxyHits atomic.Int32
	proxy := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || r.Host != issuerHost {
			t.Errorf("unexpected proxy request: %s %s", r.Method, r.Host)
		}
		proxyHits.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	proxy.Start()
	t.Setenv("HTTPS_PROXY", proxy.URL)
	t.Setenv("https_proxy", proxy.URL)
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")

	control := &http.Client{
		Timeout: time.Second,
		Transport: &http.Transport{
			Proxy:           http.ProxyFromEnvironment,
			TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13},
		},
	}
	defer control.CloseIdleConnections()
	if resp, err := control.Get(issuerURL + "/jwks"); err == nil {
		_ = resp.Body.Close()
		t.Fatal("control client bypassed the proxy")
	}
	if proxyHits.Load() != 1 || issuerHits.Load() != 0 {
		t.Fatalf("control client did not reach only the proxy: proxy=%d issuer=%d", proxyHits.Load(), issuerHits.Load())
	}

	trust, err := identity.NewTrust(identity.Config{
		Issuer: issuerURL, Roots: roots, MaxAge: 2 * time.Minute, RefreshInterval: time.Minute,
		Timeout: 2 * time.Second, MaxBytes: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	if err := trust.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	if proxyHits.Load() != 1 || issuerHits.Load() != 2 {
		t.Fatalf("expected direct discovery+JWKS fetch: proxy=%d issuer=%d", proxyHits.Load(), issuerHits.Load())
	}
}

func TestTrustSourceJSONRoundTrip(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		src  identity.TrustSource
	}{
		{
			name: "zero_clock_skew",
			src: identity.TrustSource{
				Issuer: "https://auth.example.test",
				CAFile: "system",
			},
		},
		{
			name: "explicit_clock_skew",
			src: identity.TrustSource{
				Issuer:          "https://auth.example.test",
				CAFile:          "system",
				ClockSkewMillis: 45_000,
				JWKSURL:         "https://auth.example.test/jwks",
				AllowedAlgs:     []string{"ES256", "EdDSA"},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw, err := json.Marshal(tc.src)
			if err != nil {
				t.Fatalf("json.Marshal(TrustSource): %v", err)
			}
			var got identity.TrustSource
			if err := json.Unmarshal(raw, &got); err != nil {
				t.Fatalf("json.Unmarshal(TrustSource): %v (raw=%s)", err, raw)
			}
			if got.Issuer != tc.src.Issuer || got.CAFile != tc.src.CAFile || got.ClockSkewMillis != tc.src.ClockSkewMillis ||
				got.JWKSURL != tc.src.JWKSURL || !slices.Equal(got.AllowedAlgs, tc.src.AllowedAlgs) {
				t.Fatalf("round-trip mismatch: got=%+v want=%+v", got, tc.src)
			}
		})
	}
}
