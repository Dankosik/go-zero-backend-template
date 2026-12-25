package identity_test

import (
	"context"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MicahParks/jwkset"
	"github.com/golang-jwt/jwt/v5"
	"github.com/zeromicro/go-zero/core/logx/logtest"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"example.com/backend/internal/platform/identity/bearer"
)

type exchangeProvider struct {
	server        *httptest.Server
	cfg           identity.Config
	key           signingKey
	clock         atomic.Int64
	tokenRequests atomic.Int32

	mu           sync.Mutex
	certsHandler http.HandlerFunc
	tokenHandler http.HandlerFunc
}

func newExchangeProvider(t *testing.T) *exchangeProvider {
	t.Helper()
	p := &exchangeProvider{key: newSigningKey(t, "k1")}
	p.clock.Store(time.Now().Unix())
	p.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/realms/test/protocol/openid-connect/certs":
			p.mu.Lock()
			h := p.certsHandler
			p.mu.Unlock()
			if h != nil {
				h(w, r)
				return
			}
			_ = json.MarshalWrite(w, jwkset.JWKSMarshal{Keys: []jwkset.JWKMarshal{p.key.public}})
		case "/realms/test/protocol/openid-connect/token":
			p.tokenRequests.Add(1)
			p.mu.Lock()
			h := p.tokenHandler
			p.mu.Unlock()
			if h != nil {
				h(w, r)
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(p.server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(p.server.Certificate())
	p.cfg = identity.Config{
		Issuer:          p.server.URL + "/realms/test",
		Roots:           roots,
		MaxAge:          2 * time.Minute,
		RefreshInterval: time.Minute,
		Timeout:         2 * time.Second,
		MaxBytes:        8192,
		Now:             func() time.Time { return time.Unix(p.clock.Load(), 0) },
	}
	return p
}

func (p *exchangeProvider) onToken(h http.HandlerFunc) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tokenHandler = h
}

func (p *exchangeProvider) onCerts(h http.HandlerFunc) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.certsHandler = h
}

func (p *exchangeProvider) trust(t *testing.T) *identity.Trust {
	t.Helper()
	tr, err := identity.NewTrust(p.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tr.Close)
	return tr
}

func (p *exchangeProvider) signSubject(t *testing.T, scope string, ttl int64) string {
	t.Helper()
	now := p.clock.Load()
	return p.key.sign(t, "at+jwt", jwt.MapClaims{
		"iss": p.cfg.Issuer, "aud": "portal-api", "client_id": "frontend-web", "azp": "frontend-web",
		"sub": "private-user", "sid": "private-sid", "jti": "subj-jti", "scope": scope,
		"iat": now - 5, "exp": now + ttl,
	})
}

func (p *exchangeProvider) signExchanged(t *testing.T, overrides map[string]any) string {
	t.Helper()
	now := p.clock.Load()
	claims := jwt.MapClaims{
		"iss": p.cfg.Issuer, "aud": "invitations-rpc", "client_id": "portal-api", "azp": "portal-api",
		"sub": "private-user", "sid": "private-sid", "jti": "exch-jti", "scope": "invitations.get invitations.create",
		"iat": now, "exp": now + 30,
	}
	for k, v := range overrides {
		if v == nil {
			delete(claims, k)
		} else {
			claims[k] = v
		}
	}
	return p.key.sign(t, "at+jwt", claims)
}

func (*exchangeProvider) authenticatedContext(t *testing.T, trust *identity.Trust, raw string) context.Context {
	t.Helper()
	auth, err := identity.Bearer(trust, identity.Profile{ClientID: "frontend-web", Audience: "portal-api"}, "invitations.get")
	if err != nil {
		t.Fatal(err)
	}
	gotCh := make(chan context.Context, 1)
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/invitations", nil)
	r.Header.Set("Authorization", "Bearer "+raw)
	w := httptest.NewRecorder()
	auth.Middleware(func(w http.ResponseWriter, r *http.Request) {
		gotCh <- r.Context()
		w.WriteHeader(http.StatusOK)
	})(w, r)
	if w.Code != http.StatusOK || len(gotCh) == 0 {
		t.Fatalf("bearer auth failed with HTTP %d", w.Code)
	}
	return <-gotCh
}

func TestExchangerConfigurationAndZeroValue(t *testing.T) {
	var zero identity.Exchanger
	if _, err := zero.Exchange(t.Context(), identity.ExchangeRequest{Audience: "invitations-rpc", Scopes: []string{"invitations.get"}}); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("zero Exchanger = %v, want ErrUnavailable", err)
	}
	var zeroTok identity.DelegatedToken
	if !zeroTok.RequireTransportSecurity() {
		t.Fatal("DelegatedToken did not require transport security")
	}
	if _, err := zeroTok.GetRequestMetadata(t.Context()); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("zero DelegatedToken metadata = %v, want ErrInvalid", err)
	}
	p := newExchangeProvider(t)
	trust := p.trust(t)
	validCfg := identity.ExchangeConfig{ClientID: "portal-api", ClientSecret: "secret", Timeout: time.Second, MaxBytes: 4096}
	for _, tc := range []struct {
		trust *identity.Trust
		cfg   identity.ExchangeConfig
	}{
		{nil, validCfg},
		{&identity.Trust{}, validCfg},
		{trust, identity.ExchangeConfig{ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096}},
		{trust, identity.ExchangeConfig{ClientID: "portal", ClientSecret: " ", Timeout: time.Second, MaxBytes: 4096}},
		{trust, identity.ExchangeConfig{ClientID: "portal", ClientSecret: "s", Timeout: 0, MaxBytes: 4096}},
		{trust, identity.ExchangeConfig{ClientID: "portal", ClientSecret: "s", Timeout: time.Second, MaxBytes: 0}},
	} {
		if ex, err := identity.NewExchanger(tc.trust, tc.cfg); ex != nil || !errors.Is(err, identity.ErrConfig) {
			t.Fatalf("invalid exchanger configuration got (%v, %v), want ErrConfig", ex, err)
		}
	}
}

func TestExchangerSuccessLocalGuardsAndRedaction(t *testing.T) {
	p := newExchangeProvider(t)
	trust := p.trust(t)
	const secret = "private-secret+1/2=3"
	ex, err := identity.NewExchanger(trust, identity.ExchangeConfig{
		ClientID: "portal-api", ClientSecret: secret, Timeout: time.Second, MaxBytes: 8192,
	})
	if err != nil {
		t.Fatal(err)
	}

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer func() {
		if err := provider.Shutdown(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer otel.SetTracerProvider(prev)
	logs := logtest.NewCollector(t)

	subjectRaw := p.signSubject(t, "openid invitations.get invitations.create", 120)
	ctx := p.authenticatedContext(t, trust, subjectRaw)
	exchangedRaw := p.signExchanged(t, nil)

	p.onToken(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != "portal-api" || pass != "private-secret%2B1%2F2%3D3" {
			t.Errorf("unexpected basic auth: ok=%t user=%q pass=%q", ok, user, pass)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if err := r.ParseForm(); err != nil {
			t.Errorf("parse form: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.PostForm.Get("grant_type") != "urn:ietf:params:oauth:grant-type:token-exchange" ||
			r.PostForm.Get("subject_token") != subjectRaw ||
			r.PostForm.Get("subject_token_type") != "urn:ietf:params:oauth:token-type:access_token" ||
			r.PostForm.Get("requested_token_type") != "urn:ietf:params:oauth:token-type:access_token" ||
			r.PostForm.Get("audience") != "invitations-rpc" ||
			r.PostForm.Get("scope") != "invitations.create invitations.get aud-invitations-rpc" {
			t.Errorf("unexpected exchange form: %v", r.PostForm)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.MarshalWrite(w, map[string]any{
			"access_token":      exchangedRaw,
			"token_type":        "Bearer",
			"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
			"expires_in":        30,
		})
	})

	spanCtx, span := otel.Tracer("test").Start(ctx, "exchange")
	tok, err := ex.Exchange(spanCtx, identity.ExchangeRequest{
		Audience:      "invitations-rpc",
		AudienceScope: "aud-invitations-rpc",
		Scopes:        []string{"invitations.create", "invitations.get", "invitations.create"},
	})
	span.End()
	if err != nil {
		t.Fatalf("Exchange failed: %v", err)
	}
	if tok.Access.Subject != "private-user" || tok.Access.ClientID != "portal-api" || tok.Access.SID != "private-sid" {
		t.Fatalf("unexpected delegated access: %+v", tok.Access)
	}
	md, err := tok.GetRequestMetadata(t.Context())
	if err != nil || md["authorization"] != "Bearer "+exchangedRaw || !tok.RequireTransportSecurity() {
		t.Fatalf("unexpected request metadata: %v, %v", md, err)
	}
	if strings.Contains(fmt.Sprintf("%v %+v %#v", ex, ex, ex), secret) {
		t.Fatal("Exchanger formatting exposed client secret")
	}
	if strings.Contains(fmt.Sprintf("%v %+v %#v", tok, tok, tok), exchangedRaw) {
		t.Fatal("DelegatedToken formatting exposed raw token")
	}
	if _, err := json.Marshal(tok); err == nil {
		t.Fatal("DelegatedToken unexpectedly marshaled to JSON")
	}
	if !strings.Contains(logs.String(), `"outcome":"accepted"`) {
		t.Fatalf("missing accepted exchange log: %s", logs.String())
	}
	spans := recorder.Ended()
	hasExchangeEvent := false
	for _, s := range spans {
		for _, ev := range s.Events() {
			if ev.Name == "delegation exchange" {
				hasExchangeEvent = true
			}
		}
	}
	if !hasExchangeEvent {
		t.Fatal("missing delegation exchange span event")
	}
	observed := logs.String() + fmt.Sprint(spans)
	for _, sensitive := range []string{secret, subjectRaw, exchangedRaw, "private-user", "private-sid"} {
		if strings.Contains(observed, sensitive) {
			t.Fatalf("sensitive value %q leaked into telemetry", sensitive)
		}
	}

	before := p.tokenRequests.Load()
	if _, err := ex.Exchange(t.Context(), identity.ExchangeRequest{Audience: "invitations-rpc", Scopes: []string{"invitations.get"}}); !errors.Is(err, identity.ErrMissingSubject) {
		t.Fatalf("missing subject = %v, want ErrMissingSubject", err)
	}
	otherProvider := newExchangeProvider(t)
	otherTrust := otherProvider.trust(t)
	otherSubjCtx := otherProvider.authenticatedContext(t, otherTrust, otherProvider.signSubject(t, "openid invitations.get", 120))
	if _, err := ex.Exchange(otherSubjCtx, identity.ExchangeRequest{Audience: "invitations-rpc", Scopes: []string{"invitations.get"}}); !errors.Is(err, identity.ErrMissingSubject) {
		t.Fatalf("wrong-issuer subject = %v, want ErrMissingSubject", err)
	}
	sessionlessRaw := p.key.sign(t, "at+jwt", jwt.MapClaims{
		"iss": p.cfg.Issuer, "aud": "portal-api", "client_id": "frontend-web", "azp": "frontend-web",
		"sub": "private-user", "jti": "no-sid-jti", "scope": "invitations.get",
		"iat": p.clock.Load() - 5, "exp": p.clock.Load() + 120,
	})
	sessionlessCtx := p.authenticatedContext(t, trust, sessionlessRaw)
	if _, err := ex.Exchange(sessionlessCtx, identity.ExchangeRequest{Audience: "invitations-rpc", Scopes: []string{"invitations.get"}}); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("sessionless subject = %v, want ErrInvalid", err)
	}
	for _, badReq := range []identity.ExchangeRequest{
		{Scopes: []string{"invitations.get"}},
		{Audience: "invitations-rpc"},
		{Audience: "invitations-rpc", Scopes: []string{"openid"}},
		{Audience: "invitations-rpc", Scopes: []string{"offline_access"}},
		{Audience: "invitations-rpc", AudienceScope: "bad scope", Scopes: []string{"invitations.get"}},
		{Audience: "invitations-rpc", AudienceScope: "openid", Scopes: []string{"invitations.get"}},
		{Audience: "invitations-rpc", AudienceScope: "offline_access", Scopes: []string{"invitations.get"}},
	} {
		if _, err := ex.Exchange(ctx, badReq); !errors.Is(err, identity.ErrExchangeDenied) {
			t.Fatalf("bad request %+v = %v, want ErrExchangeDenied", badReq, err)
		}
	}
	readOnlyRaw := p.signSubject(t, "openid invitations.get", 120)
	readOnlyCtx := p.authenticatedContext(t, trust, readOnlyRaw)
	if _, err := ex.Exchange(readOnlyCtx, identity.ExchangeRequest{Audience: "invitations-rpc", Scopes: []string{"invitations.get", "invitations.create"}}); !errors.Is(err, identity.ErrScopeDenied) {
		t.Fatalf("scope widening = %v, want ErrScopeDenied", err)
	}
	p.clock.Add(120)
	if _, err := ex.Exchange(ctx, identity.ExchangeRequest{Audience: "invitations-rpc", Scopes: []string{"invitations.get"}}); !errors.Is(err, identity.ErrExpired) {
		t.Fatalf("expired subject = %v, want ErrExpired", err)
	}
	if p.tokenRequests.Load() != before {
		t.Fatal("local guard contacted the provider")
	}
}

func TestExchangerRejectsBadRepliesAndClassifiesErrors(t *testing.T) {
	p := newExchangeProvider(t)
	trust := p.trust(t)
	ex, err := identity.NewExchanger(trust, identity.ExchangeConfig{
		ClientID: "portal-api", ClientSecret: "secret", Timeout: 150 * time.Millisecond, MaxBytes: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	subjectRaw := p.signSubject(t, "openid invitations.get invitations.create", 60)
	ctx := p.authenticatedContext(t, trust, subjectRaw)
	req := identity.ExchangeRequest{Audience: "invitations-rpc", Scopes: []string{"invitations.get"}}

	const validIssuedType = "urn:ietf:params:oauth:token-type:access_token"
	baseExchanged := func(overrides map[string]any) string {
		claims := map[string]any{"scope": "invitations.get"}
		maps.Copy(claims, overrides)
		return p.signExchanged(t, claims)
	}
	badReplies := map[string]func() map[string]any{
		"wrong_token_type": func() map[string]any {
			return map[string]any{"access_token": baseExchanged(nil), "token_type": "MAC", "issued_token_type": validIssuedType}
		},
		"missing_issued_type": func() map[string]any {
			return map[string]any{"access_token": baseExchanged(nil), "token_type": "Bearer"}
		},
		"refresh_returned": func() map[string]any {
			return map[string]any{"access_token": baseExchanged(nil), "token_type": "Bearer", "issued_token_type": validIssuedType, "refresh_token": "r"}
		},
		"id_token_returned": func() map[string]any {
			return map[string]any{"access_token": baseExchanged(nil), "token_type": "Bearer", "issued_token_type": validIssuedType, "id_token": "i"}
		},
		"wrong_issued_type": func() map[string]any {
			return map[string]any{"access_token": baseExchanged(nil), "token_type": "Bearer", "issued_token_type": "urn:ietf:params:oauth:token-type:id_token"}
		},
		"changed_subject": func() map[string]any {
			return map[string]any{"access_token": baseExchanged(map[string]any{"sub": "other-user"}), "token_type": "Bearer", "issued_token_type": validIssuedType}
		},
		"changed_sid": func() map[string]any {
			return map[string]any{"access_token": baseExchanged(map[string]any{"sid": "other-sid"}), "token_type": "Bearer", "issued_token_type": validIssuedType}
		},
		"extended_exp": func() map[string]any {
			return map[string]any{"access_token": baseExchanged(map[string]any{"exp": p.clock.Load() + 61}), "token_type": "Bearer", "issued_token_type": validIssuedType}
		},
		"widened_scope": func() map[string]any {
			return map[string]any{"access_token": baseExchanged(map[string]any{"scope": "invitations.get extra.scope"}), "token_type": "Bearer", "issued_token_type": validIssuedType}
		},
		"unrequested_subject_scope": func() map[string]any {
			return map[string]any{"access_token": baseExchanged(map[string]any{"scope": "invitations.get invitations.create"}), "token_type": "Bearer", "issued_token_type": validIssuedType}
		},
		"returned_openid_scope": func() map[string]any {
			return map[string]any{"access_token": baseExchanged(map[string]any{"scope": "invitations.get openid"}), "token_type": "Bearer", "issued_token_type": validIssuedType}
		},
		"missing_req_scope": func() map[string]any {
			return map[string]any{"access_token": baseExchanged(map[string]any{"scope": "invitations.create"}), "token_type": "Bearer", "issued_token_type": validIssuedType}
		},
		"missing_azp": func() map[string]any {
			return map[string]any{"access_token": baseExchanged(map[string]any{"azp": nil}), "token_type": "Bearer", "issued_token_type": validIssuedType}
		},
	}
	for name, reply := range badReplies {
		t.Run(name, func(t *testing.T) {
			p.onToken(func(w http.ResponseWriter, _ *http.Request) {
				_ = json.MarshalWrite(w, reply())
			})
			if _, err := ex.Exchange(ctx, req); !errors.Is(err, identity.ErrInvalidReply) {
				t.Fatalf("%s = %v, want ErrInvalidReply", name, err)
			}
		})
	}

	statusCases := []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{"invalid_grant", 400, `{"error":"invalid_grant"}`, identity.ErrInvalid},
		{"keycloak_invalid_token", 400, `{"error":"invalid_request","error_description":"Invalid token"}`, identity.ErrInvalid},
		{"access_denied", 403, `{"error":"access_denied","error_description":"Client is not within the token audience"}`, identity.ErrExchangeDenied},
		{"unauthorized_client_401", 401, `{"error":"unauthorized_client"}`, identity.ErrUnavailable},
		{"audience_not_found", 400, `{"error":"invalid_client","error_description":"Audience not found"}`, identity.ErrUnavailable},
		{"provider_503", 503, `{"error":"temporarily_unavailable"}`, identity.ErrUnavailable},
		{"oversize_503", 503, strings.Repeat("x", 5000), identity.ErrUnavailable},
		{"redirect", 302, ``, identity.ErrUnavailable},
	}
	for _, tc := range statusCases {
		t.Run(tc.name, func(t *testing.T) {
			p.onToken(func(w http.ResponseWriter, _ *http.Request) {
				if tc.status == 302 {
					w.Header().Set("Location", p.cfg.Issuer+"/elsewhere")
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})
			if _, err := ex.Exchange(ctx, req); !errors.Is(err, tc.want) {
				t.Fatalf("%s = %v, want %v", tc.name, err, tc.want)
			}
		})
	}

	t.Run("oversize", func(t *testing.T) {
		p.onToken(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(strings.Repeat(" ", 5000)))
		})
		if _, err := ex.Exchange(ctx, req); !errors.Is(err, identity.ErrInvalidReply) {
			t.Fatalf("oversize = %v, want ErrInvalidReply", err)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		p.onToken(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-release:
			}
		})
		if _, err := ex.Exchange(ctx, req); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("timeout = %v, want DeadlineExceeded", err)
		}
	})

	t.Run("canceled", func(t *testing.T) {
		logs := logtest.NewCollector(t)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := ex.Exchange(canceled, req); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled = %v, want Canceled", err)
		}
		if strings.Contains(logs.String(), `"unavailable"`) {
			t.Fatalf("canceled exchange logged unavailable: %s", logs.String())
		}
	})

	t.Run("jwks_outage_during_exchange_returns_unavailable", func(t *testing.T) {
		logs := logtest.NewCollector(t)
		rotatedKey := newSigningKey(t, "k2-rotated")
		subjectLong := p.signSubject(t, "openid invitations.get", 300)
		longCtx := p.authenticatedContext(t, trust, subjectLong)

		p.clock.Add(60)
		now := p.clock.Load()
		rotatedTok := rotatedKey.sign(t, "at+jwt", jwt.MapClaims{
			"iss": p.cfg.Issuer, "aud": "invitations-rpc", "client_id": "portal-api", "azp": "portal-api",
			"sub": "private-user", "sid": "private-sid", "jti": "exch-jti-2", "scope": "invitations.get",
			"iat": now, "exp": now + 30,
		})
		p.onCerts(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		})
		t.Cleanup(func() { p.onCerts(nil) })
		p.onToken(func(w http.ResponseWriter, _ *http.Request) {
			_ = json.MarshalWrite(w, map[string]any{
				"access_token":      rotatedTok,
				"token_type":        "Bearer",
				"issued_token_type": validIssuedType,
				"expires_in":        30,
			})
		})

		if _, err := ex.Exchange(longCtx, req); !errors.Is(err, identity.ErrUnavailable) || errors.Is(err, identity.ErrInvalidReply) {
			t.Fatalf("JWKS outage during exchange = %v, want ErrUnavailable", err)
		}
		if _, err := ex.Exchange(longCtx, req); !errors.Is(err, identity.ErrUnavailable) || errors.Is(err, identity.ErrInvalidReply) {
			t.Fatalf("JWKS refresh-limited during exchange = %v, want ErrUnavailable", err)
		}
		if !strings.Contains(logs.String(), `"outcome":"unavailable"`) || strings.Contains(logs.String(), `"invalid_reply"`) {
			t.Fatalf("unexpected exchange logs during JWKS outage: %s", logs.String())
		}
	})
}
