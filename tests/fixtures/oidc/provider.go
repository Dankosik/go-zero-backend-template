package identitytest

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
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
	"golang.org/x/oauth2"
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
	failNextHandshake    bool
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
	server := httptest.NewTestServer(t, p)
	p.server = server
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		p.mu.Lock()
		shouldFail := p.failNextHandshake
		fail := p.failHandshake
		p.failNextHandshake = false
		p.failHandshake = nil
		p.mu.Unlock()
		if shouldFail {
			if fail != nil {
				fail()
			}
			return nil, errors.New("test handshake failure")
		}
		return nil, nil
	}}
	server.StartTLS()
	p.Roots.AddCert(server.Certificate())
	p.Issuer = server.URL + "/realms/test"
	return p
}

func (p *Provider) FailNextHandshake(beforeFailure func()) {
	p.mu.Lock()
	p.failNextHandshake = true
	p.failHandshake = beforeFailure
	p.mu.Unlock()
	p.server.CloseClientConnections()
}

func (p *Provider) RetireSigningKey(t testing.TB) {
	t.Helper()
	private, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	kid := "test"
	if p.key.Load() != nil {
		kid = rand.Text()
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
	code := rand.Text()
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
		_ = json.MarshalWrite(w, jwkset.JWKSMarshal{Keys: []jwkset.JWKMarshal{p.key.Load().public}})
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
	if r.URL.Path == endpoint+"/revoke" {
		token := r.PostForm.Get("token")
		p.mu.Lock()
		delete(p.refreshTokens, token)
		p.mu.Unlock()
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.URL.Path != endpoint+"/token" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	var (
		g     grant
		valid bool
	)
	if refresh {
		token := r.PostForm.Get("refresh_token")
		p.mu.Lock()
		g, valid = p.refreshTokens[token]
		delete(p.refreshTokens, token)
		p.mu.Unlock()
	} else if r.PostForm.Get("grant_type") == "authorization_code" {
		p.exchanges.Add(1)
		code := r.PostForm.Get("code")
		p.mu.Lock()
		g, valid = p.codes[code]
		delete(p.codes, code)
		p.mu.Unlock()
		valid = valid && g.challenge == oauth2.S256ChallengeFromVerifier(r.PostForm.Get("code_verifier")) && g.redirect == r.PostForm.Get("redirect_uri")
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
	accessToken, err := p.sign("at+jwt", accessClaims)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	tokens := Tokens{
		Access:  accessToken,
		Refresh: rand.Text(),
		Type:    "Bearer",
		Expires: 300,
	}
	if !refresh {
		idToken, err := p.sign("JWT", map[string]any{"sub": g.subject, "sid": g.sid, "nonce": g.nonce})
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		tokens.ID = idToken
	}
	p.mu.Lock()
	p.latest = tokens
	p.refreshTokens[tokens.Refresh] = g
	p.mu.Unlock()
	_ = json.MarshalWrite(w, tokens)
}

func (p *Provider) Access(t testing.TB, subject, sid, audience string) string {
	t.Helper()
	return p.SignAccess(t, map[string]any{"sub": subject, "sid": sid, "aud": audience})
}

func (p *Provider) SignAccess(t testing.TB, claims map[string]any) string {
	t.Helper()
	raw, err := p.sign("at+jwt", claims)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func (p *Provider) SignID(t testing.TB, claims map[string]any) string {
	t.Helper()
	raw, err := p.sign("JWT", claims)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func (p *Provider) SignLogout(t testing.TB, claims map[string]any) string {
	t.Helper()
	raw, err := p.sign("logout+jwt", claims)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func (p *Provider) sign(typ string, overrides map[string]any) (string, error) {
	now := p.Now()
	claims := map[string]any{
		"iss": p.Issuer, "aud": p.client, "sub": "employee", "sid": "device-a",
		"iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(), "jti": rand.Text(),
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
	if key == nil {
		return "", errors.New("signing key unavailable")
	}
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims(claims))
	token.Header["typ"] = typ
	token.Header["kid"] = key.public.KID
	return token.SignedString(key.private)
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
	targetAud := r.PostForm.Get("audience")
	p.mu.Lock()
	client, registered := p.exchangeClients[user]
	secret := client.secret
	ttl := client.ttl
	allowedTarget := registered && client.allowedAudiences[targetAud]
	p.mu.Unlock()
	if !ok || !registered || pass != secret {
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
	now := p.Now()
	claims := jwt.MapClaims{}
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{"RS256"}),
		jwt.WithTimeFunc(func() time.Time { return now }),
		jwt.WithIssuer(p.Issuer),
		jwt.WithExpirationRequired(),
	)
	tok, err := parser.ParseWithClaims(raw, claims, func(token *jwt.Token) (any, error) {
		if token.Header["typ"] != "at+jwt" {
			return nil, errors.New("wrong typ")
		}
		return &key.private.PublicKey, nil
	})
	exp, expErr := claims.GetExpirationTime()
	if err != nil || !tok.Valid || expErr != nil || exp == nil {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"Invalid token"}`))
		return
	}
	sub, _ := claims["sub"].(string)
	sid, _ := claims["sid"].(string)
	p.mu.Lock()
	blocked := p.disabledSubjects[sub] || (sid != "" && p.revokedSIDs[sid])
	p.mu.Unlock()
	if sub == "" || blocked {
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
	if !allowedTarget {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"Requested audience not available"}`))
		return
	}
	exExp := now.Add(ttl)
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
	signed, err := p.sign("at+jwt", outClaims)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	_ = json.MarshalWrite(w, struct {
		AccessToken     string `json:"access_token"`
		TokenType       string `json:"token_type"`
		IssuedTokenType string `json:"issued_token_type"`
		ExpiresIn       int    `json:"expires_in"`
	}{
		AccessToken:     signed,
		TokenType:       "Bearer",
		IssuedTokenType: "urn:ietf:params:oauth:token-type:access_token",
		ExpiresIn:       max(1, int(exExp.Sub(now).Seconds())),
	})
}
