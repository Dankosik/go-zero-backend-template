package identitytest

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MicahParks/jwkset"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

const Secret = "client-secret-canary"

const endpoint = "/realms/test/protocol/openid-connect"

type signingKey struct {
	private *rsa.PrivateKey
	public  jwkset.JWKMarshal
}

type Provider struct {
	Issuer string
	Roots  *x509.CertPool

	client, audience, scope           string
	key                               atomic.Pointer[signingKey]
	clock                             atomic.Int64
	down                              atomic.Bool
	exchanges, refreshes, revocations atomic.Int32

	mu                   sync.Mutex
	server               *httptest.Server
	failHandshake        func()
	codes, refreshTokens map[string]grant
	refresh, revoke      http.HandlerFunc
	exchangeHandler      http.HandlerFunc
	exchangeClients      map[string]exchangeClient
	revokedSIDs          map[string]bool
	disabledSubjects     map[string]bool
	tokenExchanges       atomic.Int32
	latest               Tokens
}

type exchangeClient struct {
	secret           string
	allowedAudiences map[string]bool
	ttl              time.Duration
}

type grant struct {
	subject, sid, nonce, redirect, challenge string
	accessSubject, accessSID, accessScope    string
}

type Tokens struct {
	Access  string `json:"access_token"`
	ID      string `json:"id_token,omitempty"`
	Refresh string `json:"refresh_token"`
	Type    string `json:"token_type"`
	Expires int    `json:"expires_in"`
}

func New(t testing.TB, clientID, audience, scope string) *Provider {
	t.Helper()
	p := &Provider{
		client: clientID, audience: audience, scope: scope,
		codes: make(map[string]grant), refreshTokens: make(map[string]grant),
		exchangeClients: make(map[string]exchangeClient), revokedSIDs: make(map[string]bool),
		disabledSubjects: make(map[string]bool),
		Roots:            x509.NewCertPool(),
	}
	p.RetireSigningKey(t)
	p.clock.Store(time.Now().UnixNano())
	server := httptest.NewUnstartedServer(p)
	p.server = server
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		p.mu.Lock()
		fail := p.failHandshake
		p.failHandshake = nil
		p.mu.Unlock()
		if fail != nil {
			fail()
			return nil, errors.New("test handshake failure")
		}
		return nil, nil
	}}
	server.StartTLS()
	t.Cleanup(server.Close)
	p.Roots.AddCert(server.Certificate())
	p.Issuer = server.URL + "/realms/test"
	return p
}

func (p *Provider) FailNextHandshake(beforeFailure func()) {
	p.server.CloseClientConnections()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failHandshake = beforeFailure
}

func (p *Provider) RetireSigningKey(t testing.TB) {
	t.Helper()
	private, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	kid := "test"
	if p.key.Load() != nil {
		kid = uuid.NewString()
	}
	jwk, err := jwkset.NewJWKFromKey(&private.PublicKey, jwkset.JWKOptions{
		Metadata: jwkset.JWKMetadataOptions{KID: kid, USE: "sig", ALG: "RS256"},
	})
	if err != nil {
		t.Fatal(err)
	}
	p.key.Store(&signingKey{private: private, public: jwk.Marshal()})
}

func (p *Provider) Certificate() *x509.Certificate { return p.server.Certificate() }
func (p *Provider) Now() time.Time                 { return time.Unix(0, p.clock.Load()) }
func (p *Provider) Advance(d time.Duration)        { p.clock.Add(int64(d)) }
func (p *Provider) Down(down bool)                 { p.down.Store(down) }
func (p *Provider) Exchanges() int                 { return int(p.exchanges.Load()) }
func (p *Provider) Refreshes() int                 { return int(p.refreshes.Load()) }
func (p *Provider) Revocations() int               { return int(p.revocations.Load()) }
func (p *Provider) TokenExchanges() int            { return int(p.tokenExchanges.Load()) }

func (p *Provider) EnableTokenExchange(clientID, secret string, ttl time.Duration, audiences ...string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	allowed := make(map[string]bool, len(audiences))
	for _, aud := range audiences {
		allowed[aud] = true
	}
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	p.exchangeClients[clientID] = exchangeClient{secret: secret, allowedAudiences: allowed, ttl: ttl}
}

func (p *Provider) ExchangeHandler(handler http.HandlerFunc) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.exchangeHandler = handler
}

func (p *Provider) RevokeSession(sid string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.revokedSIDs[sid] = true
}

func (p *Provider) DisableSubject(subject string, disabled bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if disabled {
		p.disabledSubjects[subject] = true
	} else {
		delete(p.disabledSubjects, subject)
	}
}

func (p *Provider) Refresh(handler http.HandlerFunc) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.refresh = handler
}

func (p *Provider) Revoke(handler http.HandlerFunc) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.revoke = handler
}

func (p *Provider) Latest() Tokens {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.latest
}

func (p *Provider) Authorize(t testing.TB, location, subject, sid string) string {
	t.Helper()
	u, err := url.Parse(location)
	if err != nil {
		t.Fatal("invalid authorization URL")
	}
	q := u.Query()
	u.RawQuery = ""
	if u.String() != p.Issuer+"/protocol/openid-connect/auth" ||
		q.Get("client_id") != p.client || q.Get("response_type") != "code" ||
		q.Get("code_challenge_method") != "S256" || q.Get("code_challenge") == "" ||
		q.Get("nonce") == "" || q.Get("state") == "" || q.Get("redirect_uri") == "" {
		t.Fatal("invalid authorization request")
	}
	code := uuid.NewString()
	p.mu.Lock()
	p.codes[code] = grant{
		subject: subject, accessSubject: subject, sid: sid, accessSID: sid, nonce: q.Get("nonce"),
		redirect: q.Get("redirect_uri"), challenge: q.Get("code_challenge"),
	}
	p.mu.Unlock()
	return q.Get("redirect_uri") + "?" + url.Values{
		"code": {code}, "state": {q.Get("state")}, "iss": {p.Issuer},
	}.Encode()
}

func (p *Provider) ChangeAccessSubject(code, subject string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	g := p.codes[code]
	g.accessSubject = subject
	p.codes[code] = g
}

func (p *Provider) ChangeAccessSID(code, sid string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	g := p.codes[code]
	g.accessSID = sid
	p.codes[code] = g
}

func (p *Provider) ChangeAccessScope(code, scope string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	g := p.codes[code]
	g.accessScope = scope
	p.codes[code] = g
}

func (p *Provider) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Path == endpoint+"/revoke" {
		p.revocations.Add(1)
		p.mu.Lock()
		handler := p.revoke
		p.mu.Unlock()
		if handler != nil {
			handler(w, r)
			return
		}
	}
	if p.down.Load() {
		http.Error(w, "provider-error-canary", http.StatusServiceUnavailable)
		return
	}
	if r.URL.Path == endpoint+"/certs" && r.Method == http.MethodGet {
		_ = json.NewEncoder(w).Encode(jwkset.JWKSMarshal{Keys: []jwkset.JWKMarshal{p.key.Load().public}})
		return
	}
	if r.Method != http.MethodPost || r.ParseForm() != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if r.URL.Path == endpoint+"/token" && r.PostForm.Get("grant_type") == "urn:ietf:params:oauth:grant-type:token-exchange" {
		p.tokenExchanges.Add(1)
		p.mu.Lock()
		handler := p.exchangeHandler
		p.mu.Unlock()
		if handler != nil {
			handler(w, r)
			return
		}
		p.serveTokenExchange(w, r)
		return
	}
	refresh := r.URL.Path == endpoint+"/token" && r.PostForm.Get("grant_type") == "refresh_token"
	if refresh {
		p.refreshes.Add(1)
		p.mu.Lock()
		handler := p.refresh
		p.mu.Unlock()
		if handler != nil {
			handler(w, r)
			return
		}
	}
	if user, pass, ok := r.BasicAuth(); !ok || user != p.client || pass != Secret {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if r.URL.Path == endpoint+"/revoke" {
		delete(p.refreshTokens, r.PostForm.Get("token"))
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.URL.Path != endpoint+"/token" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	var g grant
	var valid bool
	if refresh {
		token := r.PostForm.Get("refresh_token")
		g, valid = p.refreshTokens[token]
		delete(p.refreshTokens, token)
	} else if r.PostForm.Get("grant_type") == "authorization_code" {
		p.exchanges.Add(1)
		code := r.PostForm.Get("code")
		g, valid = p.codes[code]
		delete(p.codes, code)
		sum := sha256.Sum256([]byte(r.PostForm.Get("code_verifier")))
		valid = valid && g.challenge == base64.RawURLEncoding.EncodeToString(sum[:]) && g.redirect == r.PostForm.Get("redirect_uri")
	}
	if !valid {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_grant"}`))
		return
	}
	accessClaims := map[string]any{"sub": g.accessSubject, "sid": g.accessSID}
	if g.accessScope != "" {
		accessClaims["scope"] = g.accessScope
	}
	p.latest = Tokens{
		Access:  p.sign("at+jwt", accessClaims),
		Refresh: uuid.NewString(), Type: "Bearer", Expires: 300,
	}
	if !refresh {
		p.latest.ID = p.sign("JWT", map[string]any{"sub": g.subject, "sid": g.sid, "nonce": g.nonce})
	}
	p.refreshTokens[p.latest.Refresh] = g
	_ = json.NewEncoder(w).Encode(p.latest)
}

func (p *Provider) Access(t testing.TB, subject, sid, audience string) string {
	t.Helper()
	return p.SignAccess(t, map[string]any{"sub": subject, "sid": sid, "aud": audience})
}

func (p *Provider) SignAccess(t testing.TB, claims map[string]any) string {
	t.Helper()
	return p.sign("at+jwt", claims)
}

func (p *Provider) SignID(t testing.TB, claims map[string]any) string {
	t.Helper()
	return p.sign("JWT", claims)
}

func (p *Provider) SignLogout(t testing.TB, claims map[string]any) string {
	t.Helper()
	return p.sign("logout+jwt", claims)
}

func (p *Provider) sign(typ string, overrides map[string]any) string {
	now := p.Now()
	claims := map[string]any{
		"iss": p.Issuer, "aud": p.client, "sub": "employee", "sid": "device-a",
		"iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(), "jti": uuid.NewString(),
	}
	switch typ {
	case "at+jwt":
		claims["aud"], claims["client_id"], claims["scope"] = p.audience, p.client, "openid "+p.scope
	case "JWT":
		claims["email"] = "employee@example.invalid"
	case "logout+jwt":
		claims["events"] = map[string]any{"http://schemas.openid.net/event/backchannel-logout": struct{}{}}
	}
	maps.Copy(claims, overrides)
	maps.DeleteFunc(claims, func(_ string, value any) bool { return value == nil })
	key := p.key.Load()
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims(claims))
	token.Header["typ"] = typ
	token.Header["kid"] = key.public.KID
	raw, err := token.SignedString(key.private)
	if err != nil {
		panic(err)
	}
	return raw
}

func (p *Provider) serveTokenExchange(w http.ResponseWriter, r *http.Request) {
	user, pass, ok := r.BasicAuth()
	if ok {
		if u, err := url.QueryUnescape(user); err == nil {
			user = u
		}
		if s, err := url.QueryUnescape(pass); err == nil {
			pass = s
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	client, registered := p.exchangeClients[user]
	if !ok || !registered || pass != client.secret {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"unauthorized_client"}`))
		return
	}
	if r.PostForm.Get("subject_token_type") != "urn:ietf:params:oauth:token-type:access_token" {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"Invalid token"}`))
		return
	}
	if reqType := r.PostForm.Get("requested_token_type"); reqType != "" && reqType != "urn:ietf:params:oauth:token-type:access_token" {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request"}`))
		return
	}
	raw := r.PostForm.Get("subject_token")
	key := p.key.Load()
	claims := jwt.MapClaims{}
	parser := jwt.NewParser(jwt.WithValidMethods([]string{"RS256"}), jwt.WithoutClaimsValidation())
	tok, err := parser.ParseWithClaims(raw, claims, func(token *jwt.Token) (any, error) {
		if token.Header["typ"] != "at+jwt" {
			return nil, errors.New("wrong typ")
		}
		return &key.private.PublicKey, nil
	})
	if err != nil || !tok.Valid || claims["iss"] != p.Issuer {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"Invalid token"}`))
		return
	}
	now := p.Now()
	exp, expErr := claims.GetExpirationTime()
	if expErr != nil || exp == nil || !now.Before(exp.Time) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"Invalid token"}`))
		return
	}
	sub, _ := claims["sub"].(string)
	sid, _ := claims["sid"].(string)
	if sub == "" || p.disabledSubjects[sub] || (sid != "" && p.revokedSIDs[sid]) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"Invalid token"}`))
		return
	}
	auds, _ := claims.GetAudience()
	azp, _ := claims["azp"].(string)
	inAudience := azp == user
	if slices.Contains(auds, user) {
		inAudience = true
	}
	if !inAudience {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":"access_denied","error_description":"Client is not within the token audience"}`))
		return
	}
	targetAud := r.PostForm.Get("audience")
	if !client.allowedAudiences[targetAud] {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"Requested audience not available"}`))
		return
	}
	exExp := now.Add(client.ttl)
	if exExp.After(exp.Time) {
		exExp = exp.Time
	}
	outClaims := map[string]any{
		"aud":       targetAud,
		"client_id": user,
		"azp":       user,
		"sub":       sub,
		"scope":     r.PostForm.Get("scope"),
		"iat":       now.Unix(),
		"exp":       exExp.Unix(),
	}
	if sid == "" {
		outClaims["sid"] = nil
	} else {
		outClaims["sid"] = sid
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"access_token":      p.sign("at+jwt", outClaims),
		"token_type":        "Bearer",
		"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
		"expires_in":        max(1, int(exExp.Sub(now).Seconds())),
	})
}
