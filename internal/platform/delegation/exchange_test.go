package delegation_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"

	"example.com/backend/internal/platform/delegation"
	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/runtime/oteltest"
)

type exchangeProvider struct {
	*bearertest.Issuer
}

func newExchangeProvider(t *testing.T) *exchangeProvider {
	t.Helper()
	return &exchangeProvider{Issuer: bearertest.NewIssuer(t)}
}

func (p *exchangeProvider) trust(t *testing.T) *identity.Trust {
	t.Helper()
	return p.Trust(t, func(c *identity.Config) {
		c.MaxBytes = 8192
	})
}

func (p *exchangeProvider) signSubject(t *testing.T, scope string, ttl int64) string {
	t.Helper()
	now := p.Clock.Load()
	return p.Sign(t, map[string]any{
		"iss": p.URL, "aud": "portal-api", "client_id": "frontend-web", "azp": "frontend-web",
		"sub": "private-user", "sid": "private-sid", "jti": "subj-jti", "scope": scope,
		"iat": now - 5, "exp": now + ttl,
	})
}

func (p *exchangeProvider) signExchanged(t *testing.T, overrides map[string]any) string {
	t.Helper()
	now := p.Clock.Load()
	claims := map[string]any{
		"iss": p.URL, "aud": "invitations-rpc", "client_id": "portal-api", "azp": "portal-api",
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
	return p.Sign(t, claims)
}

func (*exchangeProvider) authenticatedContext(t *testing.T, trust *identity.Trust, raw string) context.Context {
	t.Helper()
	return bearertest.AuthenticatedContext(t, trust, identity.Profile{ClientID: "frontend-web", Audience: "portal-api"}, "invitations.get", raw)
}

func TestExchangerConfigurationAndZeroValue(t *testing.T) {
	var zero delegation.Exchanger
	if _, err := zero.Exchange(t.Context(), "invitations", "invitations.get"); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("zero Exchanger = %v, want ErrUnavailable", err)
	}
	var zeroTok delegation.Credentials
	if !zeroTok.RequireTransportSecurity() {
		t.Fatal("Credentials did not require transport security")
	}
	if _, err := zeroTok.GetRequestMetadata(t.Context()); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("zero Credentials metadata = %v, want ErrInvalid", err)
	}
	p := newExchangeProvider(t)
	trust := p.trust(t)
	targets := map[string]delegation.Target{"inv": {Audience: "invitations-rpc"}}
	validCfg := delegation.ExchangerConfig{ClientID: "portal-api", ClientSecret: "secret", Timeout: time.Second, MaxBytes: 4096, Targets: targets}
	for _, tc := range []struct {
		trust *identity.Trust
		cfg   delegation.ExchangerConfig
	}{
		{nil, validCfg},
		{&identity.Trust{}, validCfg},
		{trust, delegation.ExchangerConfig{ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Targets: targets}},
		{trust, delegation.ExchangerConfig{ClientID: "portal", ClientSecret: " ", Timeout: time.Second, MaxBytes: 4096, Targets: targets}},
		{trust, delegation.ExchangerConfig{ClientID: "portal", ClientSecret: "s", Timeout: 0, MaxBytes: 4096, Targets: targets}},
		{trust, delegation.ExchangerConfig{ClientID: "portal", ClientSecret: "s", Timeout: time.Second, MaxBytes: 0, Targets: targets}},
	} {
		if ex, err := delegation.NewExchanger(tc.trust, tc.cfg); ex != nil || !errors.Is(err, identity.ErrConfig) {
			t.Fatalf("invalid exchanger configuration got (%v, %v), want ErrConfig", ex, err)
		}
	}
}

func TestExchangerSuccessLocalGuardsAndRedaction(t *testing.T) {
	p := newExchangeProvider(t)
	trust := p.trust(t)
	const secret = "private-secret+1/2=3"
	ex, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: secret, Timeout: time.Second, MaxBytes: 8192,
		Targets: map[string]delegation.Target{
			"invitations": {Audience: "invitations-rpc", AudienceScope: "aud-invitations-rpc"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	recorder := oteltest.RecordSpans(t)
	logs := captureLogs(t)

	subjectRaw := p.signSubject(t, "openid invitations.get invitations.create", 120)
	ctx := p.authenticatedContext(t, trust, subjectRaw)
	exchangedRaw := p.signExchanged(t, nil)

	p.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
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
	tok, err := ex.Exchange(spanCtx, "invitations", "invitations.create", "invitations.get", "invitations.create")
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
		t.Fatal("Credentials formatting exposed raw token")
	}
	if _, err := json.Marshal(tok); err == nil {
		t.Fatal("Credentials unexpectedly marshaled to JSON")
	}
	var nilEx *delegation.Exchanger
	slog.Info("exchanger_check",
		slog.Any("ex", ex),
		slog.Any("nil_ex", nilEx),
		slog.Any("cfg", delegation.ExchangerConfig{
			ClientID: "portal-api", ClientSecret: secret, Timeout: time.Second, MaxBytes: 8192,
			Targets: map[string]delegation.Target{"invitations": {Audience: "invitations-rpc"}},
		}),
		slog.Any("delegated", tok),
	)
	if !strings.Contains(logs.String(), `"ex":"[redacted]"`) ||
		!strings.Contains(logs.String(), `"nil_ex":"[redacted]"`) ||
		!strings.Contains(logs.String(), `"cfg":"[redacted]"`) ||
		!strings.Contains(logs.String(), `"delegated":"[redacted]"`) {
		t.Fatalf("missing slog redaction on exchange types: %s", logs.String())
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

	before := p.TokenRequests.Load()
	if _, err := ex.Exchange(t.Context(), "invitations", "invitations.get"); !errors.Is(err, delegation.ErrMissingSubject) {
		t.Fatalf("missing subject = %v, want ErrMissingSubject", err)
	}
	otherProvider := newExchangeProvider(t)
	otherTrust := otherProvider.trust(t)
	otherSubjCtx := otherProvider.authenticatedContext(t, otherTrust, otherProvider.signSubject(t, "openid invitations.get", 120))
	if _, err := ex.Exchange(otherSubjCtx, "invitations", "invitations.get"); !errors.Is(err, delegation.ErrMissingSubject) {
		t.Fatalf("wrong-issuer subject = %v, want ErrMissingSubject", err)
	}
	sessionlessRaw := p.Sign(t, map[string]any{
		"iss": p.URL, "aud": "portal-api", "client_id": "frontend-web", "azp": "frontend-web",
		"sub": "private-user", "jti": "no-sid-jti", "scope": "invitations.get",
		"iat": p.Clock.Load() - 5, "exp": p.Clock.Load() + 120,
	})
	sessionlessCtx := p.authenticatedContext(t, trust, sessionlessRaw)
	if _, err := ex.Exchange(sessionlessCtx, "invitations", "invitations.get"); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("sessionless subject = %v, want ErrInvalid", err)
	}
	for _, bad := range []struct {
		target string
		scopes []string
	}{
		{"unknown", []string{"invitations.get"}},
		{"invitations", nil},
		{"invitations", []string{"openid"}},
		{"invitations", []string{"offline_access"}},
		{"invitations", []string{"bad scope"}},
	} {
		if _, err := ex.Exchange(ctx, bad.target, bad.scopes...); !errors.Is(err, delegation.ErrExchangeDenied) {
			t.Fatalf("bad request %+v = %v, want ErrExchangeDenied", bad, err)
		}
	}
	readOnlyRaw := p.signSubject(t, "openid invitations.get", 120)
	readOnlyCtx := p.authenticatedContext(t, trust, readOnlyRaw)
	if _, err := ex.Exchange(readOnlyCtx, "invitations", "invitations.get", "invitations.create"); !errors.Is(err, delegation.ErrScopeDenied) {
		t.Fatalf("scope widening = %v, want ErrScopeDenied", err)
	}
	p.Clock.Add(120)
	if _, err := ex.Exchange(ctx, "invitations", "invitations.get"); !errors.Is(err, identity.ErrExpired) {
		t.Fatalf("expired subject = %v, want ErrExpired", err)
	}
	if p.TokenRequests.Load() != before {
		t.Fatal("local guard contacted the provider")
	}
}

func TestExchangerFailsClosedWhenTokenEndpointMissing(t *testing.T) {
	p := newExchangeProvider(t)
	trust := p.Trust(t, func(c *identity.Config) {
		c.JWKSURL = p.JWKSURL
	})
	ex, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: "secret", Timeout: time.Second, MaxBytes: 4096,
		Targets: map[string]delegation.Target{"invitations": {Audience: "invitations-rpc"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := p.authenticatedContext(t, trust, p.signSubject(t, "invitations.get", 120))
	if _, err := ex.Exchange(ctx, "invitations", "invitations.get"); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("missing token_endpoint = %v, want ErrUnavailable", err)
	}
}

func TestExchangeRejectsOversizeHeadersWithoutWaitingForBody(t *testing.T) {
	p := newExchangeProvider(t)
	trust := p.trust(t)
	ex, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: "secret", Timeout: 2 * time.Second, MaxBytes: 4096,
		Targets: map[string]delegation.Target{"invitations": {Audience: "invitations-rpc"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	defer close(release)
	p.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1048576")
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
		case <-release:
		}
	})
	subject := p.authenticatedContext(t, trust, p.signSubject(t, "invitations.get", 60))
	ctx, cancel := context.WithTimeout(subject, time.Second)
	defer cancel()
	if _, err := ex.Exchange(ctx, "invitations", "invitations.get"); !errors.Is(err, delegation.ErrInvalidReply) || ctx.Err() != nil {
		t.Fatalf("oversized reply = %v, caller = %v", err, ctx.Err())
	}
}

func TestExchangerRejectsBadRepliesAndClassifiesErrors(t *testing.T) {
	p := newExchangeProvider(t)
	trust := p.trust(t)
	ex, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: "secret", Timeout: 150 * time.Millisecond, MaxBytes: 4096,
		Targets: map[string]delegation.Target{"invitations": {Audience: "invitations-rpc"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	subjectRaw := p.signSubject(t, "openid invitations.get invitations.create", 60)
	ctx := p.authenticatedContext(t, trust, subjectRaw)

	const validIssuedType = "urn:ietf:params:oauth:token-type:access_token"
	baseExchanged := func(overrides map[string]any) string {
		claims := map[string]any{"scope": "invitations.get"}
		maps.Copy(claims, overrides)
		return p.signExchanged(t, claims)
	}
	badReplies := map[string]map[string]any{
		"wrong_token_type":          {"access_token": baseExchanged(nil), "token_type": "MAC", "issued_token_type": validIssuedType},
		"missing_issued_type":       {"access_token": baseExchanged(nil), "token_type": "Bearer"},
		"refresh_returned":          {"access_token": baseExchanged(nil), "token_type": "Bearer", "issued_token_type": validIssuedType, "refresh_token": "r"},
		"id_token_returned":         {"access_token": baseExchanged(nil), "token_type": "Bearer", "issued_token_type": validIssuedType, "id_token": "i"},
		"wrong_issued_type":         {"access_token": baseExchanged(nil), "token_type": "Bearer", "issued_token_type": "urn:ietf:params:oauth:token-type:id_token"},
		"changed_subject":           {"access_token": baseExchanged(map[string]any{"sub": "other-user"}), "token_type": "Bearer", "issued_token_type": validIssuedType},
		"changed_sid":               {"access_token": baseExchanged(map[string]any{"sid": "other-sid"}), "token_type": "Bearer", "issued_token_type": validIssuedType},
		"extended_exp":              {"access_token": baseExchanged(map[string]any{"exp": p.Clock.Load() + 61}), "token_type": "Bearer", "issued_token_type": validIssuedType},
		"widened_scope":             {"access_token": baseExchanged(map[string]any{"scope": "invitations.get extra.scope"}), "token_type": "Bearer", "issued_token_type": validIssuedType},
		"unrequested_subject_scope": {"access_token": baseExchanged(map[string]any{"scope": "invitations.get invitations.create"}), "token_type": "Bearer", "issued_token_type": validIssuedType},
		"returned_openid_scope":     {"access_token": baseExchanged(map[string]any{"scope": "invitations.get openid"}), "token_type": "Bearer", "issued_token_type": validIssuedType},
		"missing_req_scope":         {"access_token": baseExchanged(map[string]any{"scope": "invitations.create"}), "token_type": "Bearer", "issued_token_type": validIssuedType},
		"missing_azp":               {"access_token": baseExchanged(map[string]any{"azp": nil}), "token_type": "Bearer", "issued_token_type": validIssuedType},
	}
	for name, payload := range badReplies {
		t.Run(name, func(t *testing.T) {
			p.SetTokenHandler(func(w http.ResponseWriter, _ *http.Request) {
				_ = json.MarshalWrite(w, payload)
			})
			if _, err := ex.Exchange(ctx, "invitations", "invitations.get"); !errors.Is(err, delegation.ErrInvalidReply) {
				t.Fatalf("%s = %v, want ErrInvalidReply", name, err)
			}
		})
	}

	recorder := oteltest.RecordSpans(t)
	statusCases := []struct {
		name    string
		status  int
		body    string
		want    error
		outcome string
	}{
		{"invalid_grant", 400, `{"error":"invalid_grant"}`, identity.ErrInvalid, "invalid_grant"},
		{"provider_invalid_token", 400, `{"error":"invalid_request","error_description":"Invalid token"}`, identity.ErrInvalid, "invalid_grant"},
		{"access_denied", 403, `{"error":"access_denied","error_description":"Client is not within the token audience"}`, delegation.ErrExchangeDenied, "rejected"},
		{"unauthorized_client_401", 401, `{"error":"unauthorized_client"}`, identity.ErrUnavailable, "unavailable"},
		{"audience_not_found", 400, `{"error":"invalid_client","error_description":"Audience not found"}`, identity.ErrUnavailable, "unavailable"},
		{"provider_503", 503, `{"error":"temporarily_unavailable"}`, identity.ErrUnavailable, "unavailable"},
		{"oversize_503", 503, strings.Repeat("x", 5000), identity.ErrUnavailable, "unavailable"},
		{"redirect", 302, ``, identity.ErrUnavailable, "unavailable"},
	}
	for _, tc := range statusCases {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			p.SetTokenHandler(func(w http.ResponseWriter, _ *http.Request) {
				if tc.status == 302 {
					w.Header().Set("Location", p.URL+"/elsewhere")
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})
			spanCtx, span := otel.Tracer("test").Start(ctx, tc.name)
			_, err := ex.Exchange(spanCtx, "invitations", "invitations.get")
			span.End()
			if !errors.Is(err, tc.want) {
				t.Fatalf("%s = %v, want %v", tc.name, err, tc.want)
			}
			logged := logs.String()
			if strings.Count(logged, `"msg":"delegation exchange"`) != 1 ||
				!strings.Contains(logged, `"outcome":"`+tc.outcome+`"`) {
				t.Fatalf("want exactly one exchange log with outcome %q, got %s", tc.outcome, logged)
			}
			spans := recorder.Ended()
			if len(spans) == 0 || spans[len(spans)-1].Name() != tc.name {
				t.Fatal("missing exchange span")
			}
			events := spans[len(spans)-1].Events()
			if len(events) != 1 || events[0].Name != "delegation exchange" ||
				len(events[0].Attributes) != 1 || events[0].Attributes[0].Key != "outcome" ||
				events[0].Attributes[0].Value.AsString() != tc.outcome {
				t.Fatalf("want exactly one exchange span event with outcome %q, got %+v", tc.outcome, events)
			}
		})
	}

	t.Run("oversize", func(t *testing.T) {
		p.SetTokenHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(strings.Repeat(" ", 5000)))
		})
		if _, err := ex.Exchange(ctx, "invitations", "invitations.get"); !errors.Is(err, delegation.ErrInvalidReply) {
			t.Fatalf("oversize = %v, want ErrInvalidReply", err)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		p.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-release:
			}
		})
		if _, err := ex.Exchange(ctx, "invitations", "invitations.get"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("timeout = %v, want DeadlineExceeded", err)
		}
	})

	t.Run("canceled", func(t *testing.T) {
		logs := captureLogs(t)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := ex.Exchange(canceled, "invitations", "invitations.get"); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled = %v, want Canceled", err)
		}
		if strings.Contains(logs.String(), `"unavailable"`) {
			t.Fatalf("canceled exchange logged unavailable: %s", logs.String())
		}
	})

	t.Run("non_200_body_timeout", func(t *testing.T) {
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		p.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", "64")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("{"))
			_ = http.NewResponseController(w).Flush()
			select {
			case <-r.Context().Done():
			case <-release:
			}
		})
		if _, err := ex.Exchange(ctx, "invitations", "invitations.get"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("non-200 slow body timeout = %v, want DeadlineExceeded", err)
		}
	})

	t.Run("non_200_body_canceled", func(t *testing.T) {
		logs := captureLogs(t)
		var wg sync.WaitGroup
		defer wg.Wait()
		headersSent := make(chan struct{})
		signalHeaders := sync.OnceFunc(func() { close(headersSent) })
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		p.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", "64")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("{"))
			_ = http.NewResponseController(w).Flush()
			signalHeaders()
			select {
			case <-r.Context().Done():
			case <-release:
			}
		})
		cancelCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		wg.Go(func() {
			select {
			case <-headersSent:
				cancel()
			case <-release:
			}
		})
		if _, err := ex.Exchange(cancelCtx, "invitations", "invitations.get"); !errors.Is(err, context.Canceled) {
			t.Fatalf("non-200 slow body cancel = %v, want Canceled", err)
		}
		if strings.Contains(logs.String(), `"rejected"`) || strings.Contains(logs.String(), `"unavailable"`) {
			t.Fatalf("canceled non-200 body logged unexpected outcome: %s", logs.String())
		}
	})

	t.Run("jwks_outage_during_exchange_returns_unavailable", func(t *testing.T) {
		logs := captureLogs(t)
		rotatedKey := bearertest.NewRSAKey(t, "k2-rotated")
		subjectLong := p.signSubject(t, "openid invitations.get", 300)
		longCtx := p.authenticatedContext(t, trust, subjectLong)

		p.Clock.Add(60)
		now := p.Clock.Load()
		rotatedTok := rotatedKey.Sign(t, "at+jwt", map[string]any{
			"iss": p.URL, "aud": "invitations-rpc", "client_id": "portal-api", "azp": "portal-api",
			"sub": "private-user", "sid": "private-sid", "jti": "exch-jti-2", "scope": "invitations.get",
			"iat": now, "exp": now + 30,
		})
		p.SetCertsHandler(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		})
		t.Cleanup(func() { p.SetCertsHandler(nil) })
		p.SetTokenHandler(func(w http.ResponseWriter, _ *http.Request) {
			_ = json.MarshalWrite(w, map[string]any{
				"access_token":      rotatedTok,
				"token_type":        "Bearer",
				"issued_token_type": validIssuedType,
				"expires_in":        30,
			})
		})

		if _, err := ex.Exchange(longCtx, "invitations", "invitations.get"); !errors.Is(err, identity.ErrUnavailable) || errors.Is(err, delegation.ErrInvalidReply) {
			t.Fatalf("JWKS outage during exchange = %v, want ErrUnavailable", err)
		}
		if _, err := ex.Exchange(longCtx, "invitations", "invitations.get"); !errors.Is(err, identity.ErrUnavailable) || errors.Is(err, delegation.ErrInvalidReply) {
			t.Fatalf("JWKS refresh-limited during exchange = %v, want ErrUnavailable", err)
		}
		if !strings.Contains(logs.String(), `"outcome":"unavailable"`) || strings.Contains(logs.String(), `"invalid_reply"`) {
			t.Fatalf("unexpected exchange logs during JWKS outage: %s", logs.String())
		}
	})
}
