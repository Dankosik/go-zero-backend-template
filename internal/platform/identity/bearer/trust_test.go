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
	"testing"
	"time"

	"github.com/MicahParks/jwkset"
	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/net/dns/dnsmessage"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/tlsroots"
)

type signingKey struct {
	private *rsa.PrivateKey
	public  jwkset.JWKMarshal
}

func newSigningKey(t *testing.T, kid string) signingKey {
	t.Helper()
	private, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	jwk, err := jwkset.NewJWKFromKey(&private.PublicKey, jwkset.JWKOptions{
		Metadata: jwkset.JWKMetadataOptions{KID: kid, USE: "sig", ALG: "RS256"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return signingKey{private: private, public: jwk.Marshal()}
}

func (k signingKey) sign(t *testing.T, typ string, c jwt.MapClaims) string {
	t.Helper()
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, c)
	token.Header["typ"] = typ
	token.Header["kid"] = k.public.KID
	raw, err := token.SignedString(k.private)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

type keySource struct {
	cfg      identity.Config
	cert     *x509.Certificate
	handler  atomic.Pointer[http.HandlerFunc]
	requests atomic.Int32
	clock    atomic.Int64
}

func newKeySource(t *testing.T) *keySource {
	t.Helper()
	s := &keySource{}
	s.handle(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.requests.Add(1)
		if r.Method != http.MethodGet || r.URL.RequestURI() != "/realms/test/protocol/openid-connect/certs" {
			t.Errorf("unexpected JWKS request %s %s", r.Method, r.URL.RequestURI())
			w.WriteHeader(http.StatusNotFound)
			return
		}
		handler := s.handler.Load()
		if handler == nil || *handler == nil {
			t.Error("missing JWKS test handler")
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		(*handler)(w, r)
	}))
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	s.cert = server.Certificate()
	roots.AddCert(s.cert)
	s.clock.Store(time.Now().Unix())
	s.cfg = identity.Config{
		Issuer: server.URL + "/realms/test", Roots: roots, MaxAge: 2 * time.Minute, RefreshInterval: time.Minute,
		Timeout: 2 * time.Second, MaxBytes: 4096, Now: func() time.Time { return time.Unix(s.clock.Load(), 0) },
	}
	return s
}

func (s *keySource) handle(h http.HandlerFunc) { s.handler.Store(&h) }

func (s *keySource) publish(entries ...jwkset.JWKMarshal) {
	s.handle(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.MarshalWrite(w, jwkset.JWKSMarshal{Keys: entries})
	})
}

func (s *keySource) trust(t *testing.T) *identity.Trust {
	t.Helper()
	trust, err := identity.NewTrust(s.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	return trust
}

func (s *keySource) claims(typ string) jwt.MapClaims {
	c := jwt.MapClaims{"sub": "user", "iss": s.cfg.Issuer, "aud": "web", "iat": s.clock.Load(), "exp": s.clock.Load() + 600, "sid": "session"}
	switch typ {
	case "at+jwt":
		c["aud"] = "api"
		c["client_id"] = "web"
		c["jti"] = "access"
		c["scope"] = "create read"
	case "JWT":
		c["nonce"] = "nonce"
	case "logout+jwt":
		c["jti"] = "logout"
		c["events"] = map[string]any{"http://schemas.openid.net/event/backchannel-logout": struct{}{}}
	}
	return c
}

func TestTrustRejectsIncompleteSettings(t *testing.T) {
	s := newKeySource(t)
	for _, issuer := range []string{
		"", "http://host/realms/test", "https://host", "https://host/realms/", "https://host/realms/test/",
		"https://host:99999/realms/test", "https://host:09443/realms/test", "https://127.0.0.1:09443/realms/test",
		"https://0.0.0.0:9443/realms/test", "https://[::]:9443/realms/test",
		"https://[::ffff:127.0.0.1]:9443/realms/test", "https://224.0.0.1:9443/realms/test",
		"https://[0:0::1]:9443/realms/test", "https://HOST.test/realms/test",
		"https://a,b/realms/test", "https://bad_host/realms/test", "https://-bad/realms/test",
		"https://host/realms/../test", "https://host/realms/test?override",
		"https://host/realms/test#fragment", "https://user@host/realms/test", "https://host/realms/test%2Fadmin",
		"https://*/realms/test", "https://host/realms/*",
	} {
		cfg := s.cfg
		cfg.Issuer = issuer
		if trust, err := identity.NewTrust(cfg); err == nil || !errors.Is(err, identity.ErrConfig) || errors.Is(err, identity.ErrUnavailable) {
			if trust != nil {
				trust.Close()
			}
			t.Errorf("issuer %q: got (%v, %v), want nil and ErrConfig", issuer, trust, err)
		}
	}
	for _, issuer := range []string{
		"https://127.0.0.1:9443/realms/test",
		"https://[::1]:9443/realms/test",
		"https://auth.example.com/realms/prod",
	} {
		cfg := s.cfg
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
		func(c *identity.Config) { c.MaxAge = c.RefreshInterval - 1 },
		func(c *identity.Config) { c.RefreshInterval = 0 },
		func(c *identity.Config) { c.Timeout = 0 },
		func(c *identity.Config) { c.MaxBytes = 0 },
	} {
		cfg := s.cfg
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
	if s.requests.Load() != 0 {
		t.Fatal("setup contacted provider")
	}
}

func TestKeyRotationReplacesAllWarmProfiles(t *testing.T) {
	s := newKeySource(t)
	trust := s.trust(t)
	k1, k2 := newSigningKey(t, "first"), newSigningKey(t, "second")
	check := func(k signingKey, want error) {
		t.Helper()
		ctx := t.Context()
		bind := identity.IDBinding{ClientID: "web", Nonce: "nonce", AccessToken: "access"}
		access, accessErr := trust.Access(ctx, k.sign(t, "at+jwt", s.claims("at+jwt")), identity.Profile{ClientID: "web", Audience: "api"})
		id, idErr := trust.VerifyLoginID(ctx, k.sign(t, "JWT", s.claims("JWT")), bind)
		refresh, refreshErr := trust.VerifyRefreshID(ctx, k.sign(t, "JWT", s.claims("JWT")), bind)
		logout, logoutErr := trust.VerifyLogout(ctx, k.sign(t, "logout+jwt", s.claims("logout+jwt")), "web")
		for name, err := range map[string]error{"access": accessErr, "id": idErr, "refresh": refreshErr, "logout": logoutErr} {
			if !errors.Is(err, want) {
				t.Fatalf("%s %s = %v, want %v", name, k.public.KID, err, want)
			}
		}
		if want == nil && (id != refresh || id != logout || id.Subject != access.Subject || id.SID != access.SID ||
			id.Issuer != s.cfg.Issuer || !access.HasScope("read") || access.HasScope("rea")) {
			t.Fatal("profiles disagree on verified identity or scope")
		}
	}
	s.publish(k1.public)
	check(k1, nil)
	check(k2, identity.ErrInvalid)
	s.publish(k1.public, k2.public)
	s.clock.Add(60)
	check(k2, nil)
	check(k1, nil)
	s.publish(k2.public)
	s.clock.Add(60)
	check(k1, identity.ErrInvalid)
	check(k2, nil)
	if got := s.requests.Load(); got != 3 {
		t.Fatalf("got %d requests, want three shared snapshots", got)
	}
}

func TestKeyOutageHasBoundedTrustAndColdRecovery(t *testing.T) {
	s := newKeySource(t)
	trust := s.trust(t)
	k := newSigningKey(t, "known")
	raw := k.sign(t, "JWT", s.claims("JWT"))
	bind := identity.IDBinding{ClientID: "web", Nonce: "nonce", AccessToken: "access"}
	check := func(want error) {
		t.Helper()
		_, err := trust.VerifyLoginID(t.Context(), raw, bind)
		if !errors.Is(err, want) {
			t.Fatalf("VerifyLoginID = %v, want %v", err, want)
		}
	}
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("cold readiness = %v", err)
	}
	check(identity.ErrRefreshLimited)
	s.publish(k.public)
	s.clock.Add(60)
	check(nil)
	s.publish()
	s.clock.Add(60)
	check(nil)
	unknown := k
	unknown.public.KID = "unknown"
	missing := unknown.sign(t, "JWT", s.claims("JWT"))
	if _, err := trust.VerifyLoginID(t.Context(), missing, bind); !errors.Is(err, identity.ErrRefreshLimited) {
		t.Fatalf("unconfirmed absence = %v", err)
	}
	s.handle(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("{")) })
	s.clock.Add(59)
	check(nil)
	s.clock.Add(1)
	if _, err := trust.VerifyLoginID(t.Context(), missing, bind); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("failed refresh = %v", err)
	}
	check(identity.ErrRefreshLimited)
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrRefreshLimited) {
		t.Fatalf("expired readiness = %v", err)
	}
	s.publish(k.public)
	s.clock.Add(60)
	check(nil)
	if _, err := trust.VerifyLoginID(t.Context(), missing, bind); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("confirmed absence = %v", err)
	}
}

func TestJWKSRequiresUsableSigningKeys(t *testing.T) {
	s := newKeySource(t)
	trust := s.trust(t)
	good := newSigningKey(t, "signing").public
	enc := good
	enc.USE = "enc"
	enc.KID = "encryption"
	rs512 := good
	rs512.ALG = "RS512"
	rs512.KID = "rs512"
	invalid := good
	invalid.N = "invalid"

	weakPrivate, err := rsa.GenerateKey(rand.Reader, 1024)
	if err != nil {
		t.Fatal(err)
	}
	weakJWK, err := jwkset.NewJWKFromKey(&weakPrivate.PublicKey, jwkset.JWKOptions{
		Metadata: jwkset.JWKMetadataOptions{KID: "rsa1024", USE: "sig", ALG: "RS256"},
	})
	if err != nil {
		t.Fatal(err)
	}
	weakRSA := weakJWK.Marshal()

	withPrivateD := good
	withPrivateD.KID = "private-d"
	withPrivateD.D = "AQAB"

	withX5U := good
	withX5U.KID = "x5u"
	withX5U.X5U = "https://untrusted.example.test/cert.pem"

	keyOpsSign := good
	keyOpsSign.KID = "ops-sign"
	keyOpsSign.KEYOPS = []jwkset.KEYOPS{"sign"}

	keyOpsVerifyAndSign := good
	keyOpsVerifyAndSign.KID = "ops-verify-sign"
	keyOpsVerifyAndSign.KEYOPS = []jwkset.KEYOPS{"verify", "sign"}

	for _, set := range [][]jwkset.JWKMarshal{
		{},
		{enc},
		{rs512},
		{invalid},
		{good, good},
		{weakRSA},
		{good, weakRSA},
		{withPrivateD},
		{good, withPrivateD},
		{withX5U},
		{good, withX5U},
		{keyOpsSign},
		{good, keyOpsSign},
		{keyOpsVerifyAndSign},
	} {
		s.publish(set...)
		s.clock.Add(60)
		if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
			t.Fatalf("unusable set = %v", err)
		}
	}
	verifyOnly := good
	verifyOnly.KEYOPS = []jwkset.KEYOPS{"verify"}
	s.publish(enc, verifyOnly)
	s.clock.Add(60)
	if err := trust.Ready(t.Context()); err != nil {
		t.Fatalf("mixed set with verify key_ops = %v", err)
	}
}

func TestJWKSRejectsRedirectAndOversizeBody(t *testing.T) {
	s := newKeySource(t)
	trust := s.trust(t)
	s.handle(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, s.cfg.Issuer+"/another", http.StatusTemporaryRedirect)
	})
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) || s.requests.Load() != 1 {
		t.Fatalf("redirect = %v, requests = %d", err, s.requests.Load())
	}
	key := newSigningKey(t, "signing")
	s.handle(func(w http.ResponseWriter, _ *http.Request) {
		_ = http.NewResponseController(w).Flush()
		_ = json.MarshalWrite(w, jwkset.JWKSMarshal{Keys: []jwkset.JWKMarshal{key.public}})
		_, _ = w.Write([]byte(strings.Repeat(" ", int(s.cfg.MaxBytes))))
	})
	s.clock.Add(60)
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("oversize body = %v", err)
	}
}

func TestTrustFreezesTheConfiguredRoots(t *testing.T) {
	s := newKeySource(t)
	key := newSigningKey(t, "key")
	s.publish(key.public)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.private.PublicKey, key.private)
	if err != nil {
		t.Fatal(err)
	}
	unrelated, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	s.cfg.Roots = x509.NewCertPool()
	s.cfg.Roots.AddCert(unrelated)
	trust := s.trust(t)
	s.cfg.Roots.AddCert(s.cert)
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("untrusted source = %v", err)
	}
	if resp, err := trust.Client().Get(trust.Issuer() + "/protocol/openid-connect/certs"); err == nil {
		resp.Body.Close()
		t.Fatal("client accepted trust added after setup")
	}
	if s.requests.Load() != 0 {
		t.Fatal("untrusted provider received an HTTP request")
	}
	if err := s.trust(t).Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentMissesShareOneBoundedFetch(t *testing.T) {
	s := newKeySource(t)
	trust := s.trust(t)
	key := newSigningKey(t, "known")
	s.publish(key.public)
	if err := trust.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	key.public.KID = "new"
	token := key.sign(t, "JWT", s.claims("JWT"))
	bind := identity.IDBinding{ClientID: "web", Nonce: "nonce", AccessToken: "access"}
	var workers sync.WaitGroup
	defer workers.Wait()
	started, release := make(chan struct{}, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	s.handle(func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_ = json.MarshalWrite(w, jwkset.JWKSMarshal{Keys: []jwkset.JWKMarshal{key.public}})
	})
	s.clock.Add(60)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := make(chan error, 1)
	workers.Go(func() {
		_, err := trust.VerifyLoginID(ctx, token, bind)
		first <- err
	})
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("refresh never started")
	}
	probeCtx, stopProbe := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer stopProbe()
	if _, err := trust.VerifyLoginID(probeCtx, token, bind); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("concurrent waiter did not block on in-flight refresh: %v", err)
	}
	const n = 32
	results := make(chan error, n)
	var ready sync.WaitGroup
	ready.Add(n)
	for range n {
		workers.Go(func() {
			ready.Done()
			_, err := trust.VerifyLoginID(t.Context(), token, bind)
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
	if s.requests.Load() != 2 {
		t.Fatalf("requests = %d", s.requests.Load())
	}
}

func TestShutdownAndTimeoutCancelProviderRequest(t *testing.T) {
	for _, stop := range []bool{false, true} {
		s := newKeySource(t)
		if !stop {
			s.cfg.Timeout = 200 * time.Millisecond
		}
		trust := s.trust(t)
		started, ended := make(chan struct{}), make(chan struct{})
		s.handle(func(w http.ResponseWriter, r *http.Request) {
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
		s.clock.Add(60)
		if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) || s.requests.Load() != 1 {
			t.Fatalf("closed trust = %v, requests = %d", err, s.requests.Load())
		}
	}
}

func TestZeroTrustFailsClosed(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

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
			if resp, err := tc.trust.Client().Get(srv.URL); !errors.Is(err, identity.ErrUnavailable) || hits.Load() != 0 {
				if resp != nil {
					_ = resp.Body.Close()
				}
				t.Fatalf("Client() did not fail closed: err=%v hits=%d", err, hits.Load())
			}
			tc.trust.Close()
			if tc.trust.Issuer() != "" {
				t.Fatal("uninitialized Trust returned non-empty issuer")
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
			if _, err := tc.trust.VerifyLoginID(t.Context(), "a.b.c", identity.IDBinding{ClientID: "web", Nonce: "nonce", AccessToken: "access"}); !errors.Is(err, identity.ErrUnavailable) {
				t.Fatalf("VerifyLoginID() = %v, want ErrUnavailable", err)
			}
			if _, err := tc.trust.VerifyRefreshID(t.Context(), "a.b.c", identity.IDBinding{ClientID: "web", Nonce: "nonce", AccessToken: "access"}); !errors.Is(err, identity.ErrUnavailable) {
				t.Fatalf("VerifyRefreshID() = %v, want ErrUnavailable", err)
			}
			if _, err := tc.trust.VerifyLogout(t.Context(), "a.b.c", "web"); !errors.Is(err, identity.ErrUnavailable) {
				t.Fatalf("VerifyLogout() = %v, want ErrUnavailable", err)
			}
		})
	}

	s := newKeySource(t)
	trust := s.trust(t)
	clientBeforeClose := trust.Client()
	if _, mutable := clientBeforeClose.Transport.(*http.Transport); mutable {
		t.Fatal("Trust.Client() exposed mutable *http.Transport")
	}
	trust.Close()
	for name, client := range map[string]*http.Client{"existing": clientBeforeClose, "fresh": trust.Client()} {
		if resp, err := client.Get(trust.Issuer() + "/protocol/openid-connect/certs"); !errors.Is(err, identity.ErrUnavailable) {
			if resp != nil {
				_ = resp.Body.Close()
			}
			t.Fatalf("%s Client() after Close() = %v, want ErrUnavailable", name, err)
		}
	}
	if s.requests.Load() != 0 {
		t.Fatalf("closed trust client made %d outbound requests", s.requests.Load())
	}
}

func TestTrustRequiresTLS13(t *testing.T) {
	key := newSigningKey(t, "k")
	var hits atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_ = json.MarshalWrite(w, jwkset.JWKSMarshal{Keys: []jwkset.JWKMarshal{key.public}})
	}))
	srv.TLS = &tls.Config{MaxVersion: tls.VersionTLS12}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	trust, err := identity.NewTrust(identity.Config{
		Issuer: srv.URL + "/realms/test", Roots: roots,
		MaxAge: 2 * time.Minute, RefreshInterval: time.Minute, Timeout: time.Second, MaxBytes: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("Ready() on TLS 1.2 = %v, want ErrUnavailable", err)
	}
	if resp, err := trust.Client().Get(trust.Issuer() + "/protocol/openid-connect/certs"); err == nil {
		_ = resp.Body.Close()
		t.Fatal("Client() accepted TLS 1.2")
	}
	if hits.Load() != 0 {
		t.Fatalf("TLS 1.2 server received %d requests", hits.Load())
	}
}

func TestOpenTrustDistinguishesConfigFromProviderOutage(t *testing.T) {
	s := newKeySource(t)
	dir := t.TempDir()
	const canary = "identityTrustCanaryPath881"
	caFile := filepath.Join(dir, "issuer.crt")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.cert.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	badPEM := filepath.Join(dir, "bad_"+canary+".crt")
	if err := os.WriteFile(badPEM, []byte("not pem "+canary), 0o600); err != nil {
		t.Fatal(err)
	}

	valid := identity.TrustSource{Issuer: s.cfg.Issuer, CAFile: caFile}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid TrustSource failed Validate: %v", err)
	}
	if err := (identity.TrustSource{Issuer: s.cfg.Issuer, CAFile: filepath.Join(dir, "unmounted.crt")}).Validate(); err != nil {
		t.Fatalf("TrustSource.Validate touched disk for unmounted path: %v", err)
	}

	for name, src := range map[string]identity.TrustSource{
		"http_issuer":      {Issuer: "http://127.0.0.1:9443/realms/test", CAFile: caFile},
		"empty_ca":         {Issuer: s.cfg.Issuer, CAFile: ""},
		"blank_ca":         {Issuer: s.cfg.Issuer, CAFile: "   "},
		"system_ca":        {Issuer: s.cfg.Issuer, CAFile: "system"},
		"padded_system_ca": {Issuer: s.cfg.Issuer, CAFile: " system "},
	} {
		t.Run("validate_"+name, func(t *testing.T) {
			if err := src.Validate(); !errors.Is(err, identity.ErrConfig) || errors.Is(err, identity.ErrUnavailable) {
				t.Fatalf("TrustSource(%s).Validate() = %v, want ErrConfig", name, err)
			}
		})
	}

	for name, src := range map[string]identity.TrustSource{
		"system_ca":      {Issuer: s.cfg.Issuer, CAFile: "system"},
		"missing_ca":     {Issuer: s.cfg.Issuer, CAFile: filepath.Join(dir, "missing_"+canary)},
		"directory_ca":   {Issuer: s.cfg.Issuer, CAFile: dir},
		"invalid_ca_pem": {Issuer: s.cfg.Issuer, CAFile: badPEM},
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
	if s.requests.Load() != 0 {
		t.Fatal("invalid OpenTrust contacted provider")
	}

	trust, err := identity.OpenTrust(valid)
	if err != nil {
		t.Fatalf("OpenTrust during outage failed: %v", err)
	}
	defer trust.Close()
	if s.requests.Load() != 0 {
		t.Fatal("OpenTrust contacted provider before Ready")
	}
	if err := trust.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) || errors.Is(err, identity.ErrConfig) {
		t.Fatalf("Ready during 503 outage = %v, want ErrUnavailable", err)
	}

	key := newSigningKey(t, "k1")
	s.publish(key.public)
	healthy, err := identity.OpenTrust(valid)
	if err != nil {
		t.Fatalf("OpenTrust failed: %v", err)
	}
	defer healthy.Close()
	access, err := healthy.Access(t.Context(), key.sign(t, "at+jwt", s.claims("at+jwt")), identity.Profile{ClientID: "web", Audience: "api"})
	if err != nil || access.Subject != "user" || !access.HasScope("read") {
		t.Fatalf("Access = (%+v, %v)", access, err)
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

	key := newSigningKey(t, "k1")
	var issuerHits atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		issuerHits.Add(1)
		if r.URL.RequestURI() != "/realms/test/protocol/openid-connect/certs" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.MarshalWrite(w, jwkset.JWKSMarshal{Keys: []jwkset.JWKMarshal{key.public}})
	}))
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}},
		MinVersion:   tls.VersionTLS13,
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	issuerHost := net.JoinHostPort(host, port)
	issuerURL := "https://" + issuerHost + "/realms/test"

	var proxyHits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || r.Host != issuerHost {
			t.Errorf("unexpected proxy request: %s %s", r.Method, r.Host)
		}
		proxyHits.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(proxy.Close)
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
	if resp, err := control.Get(issuerURL + "/protocol/openid-connect/certs"); err == nil {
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
	if proxyHits.Load() != 1 || issuerHits.Load() != 1 {
		t.Fatalf("expected direct JWKS fetch: proxy=%d issuer=%d", proxyHits.Load(), issuerHits.Load())
	}
}
