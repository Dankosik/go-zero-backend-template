package identitytest_test

import (
	"crypto/tls"
	"encoding/json/v2"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"golang.org/x/oauth2"

	identitytest "example.com/backend/tests/fixtures/oidc"
)

func TestProviderPKCEJWKSAndTokenExchange(t *testing.T) {
	t.Parallel()
	p := identitytest.New(t, "web-client", "api-aud", "items.read")
	client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: p.Roots, MinVersion: tls.VersionTLS13},
		},
		Timeout: 5 * time.Second,
	}

	jwksResp, err := client.Get(p.Issuer + "/protocol/openid-connect/certs")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = jwksResp.Body.Close() }()
	var jwks struct {
		Keys []struct {
			KID string `json:"kid"`
			KTY string `json:"kty"`
			ALG string `json:"alg"`
		} `json:"keys"`
	}
	if err := json.UnmarshalRead(jwksResp.Body, &jwks); err != nil || len(jwks.Keys) != 1 || jwks.Keys[0].KID != "test" || jwks.Keys[0].ALG != "RS256" {
		t.Fatalf("unexpected JWKS: err=%v jwks=%+v", err, jwks)
	}

	verifier := oauth2.GenerateVerifier()
	challenge := oauth2.S256ChallengeFromVerifier(verifier)
	authURL := p.Issuer + "/protocol/openid-connect/auth?" + url.Values{
		"client_id":             {"web-client"},
		"response_type":         {"code"},
		"code_challenge_method": {"S256"},
		"code_challenge":        {challenge},
		"nonce":                 {"n1"},
		"state":                 {"s1"},
		"redirect_uri":          {"https://app.test/cb"},
	}.Encode()
	cbURL, err := url.Parse(p.Authorize(t, authURL, "alice", "sid-1"))
	if err != nil {
		t.Fatal(err)
	}
	code := cbURL.Query().Get("code")
	if code == "" {
		t.Fatal("missing authorization code")
	}

	postForm := func(form url.Values, user, pass string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, p.Issuer+"/protocol/openid-connect/token", strings.NewReader(form.Encode()))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.SetBasicAuth(user, pass)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	tokResp := postForm(url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"code_verifier": {verifier},
		"redirect_uri":  {"https://app.test/cb"},
	}, "web-client", identitytest.Secret)
	defer func() { _ = tokResp.Body.Close() }()
	if tokResp.StatusCode != http.StatusOK {
		t.Fatalf("code exchange status = %d, want 200", tokResp.StatusCode)
	}
	var tokens identitytest.Tokens
	if err := json.UnmarshalRead(tokResp.Body, &tokens); err != nil || tokens.Access == "" || tokens.Refresh == "" || tokens.ID == "" {
		t.Fatalf("unexpected tokens: err=%v tokens=%+v", err, tokens)
	}

	p.EnableTokenExchange("portal", "portal-secret", 30*time.Second, "rpc-aud")
	exchange := func(subjectToken string) int {
		t.Helper()
		resp := postForm(url.Values{
			"grant_type":         {"urn:ietf:params:oauth:grant-type:token-exchange"},
			"subject_token_type": {"urn:ietf:params:oauth:token-type:access_token"},
			"subject_token":      {subjectToken},
			"audience":           {"rpc-aud"},
			"scope":              {"items.read"},
		}, "portal", "portal-secret")
		defer func() { _ = resp.Body.Close() }()
		return resp.StatusCode
	}

	goodTok := p.SignAccess(t, map[string]any{"sub": "alice", "sid": "sid-1", "aud": "portal"})
	if status := exchange(goodTok); status != http.StatusOK {
		t.Fatalf("valid token exchange status = %d, want 200", status)
	}
	wrongIss := p.SignAccess(t, map[string]any{"iss": "https://other.test", "sub": "alice", "aud": "portal"})
	if status := exchange(wrongIss); status != http.StatusBadRequest {
		t.Fatalf("wrong issuer token exchange status = %d, want 400", status)
	}
	futureNBF := p.SignAccess(t, map[string]any{"sub": "alice", "aud": "portal", "nbf": p.Now().Add(time.Minute).Unix()})
	if status := exchange(futureNBF); status != http.StatusBadRequest {
		t.Fatalf("future nbf token exchange status = %d, want 400", status)
	}
	p.Advance(10 * time.Minute)
	if status := exchange(goodTok); status != http.StatusBadRequest {
		t.Fatalf("expired token exchange status = %d, want 400", status)
	}

	p.RetireSigningKey(t)
	rotatedResp, err := client.Get(p.Issuer + "/protocol/openid-connect/certs")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rotatedResp.Body.Close() }()
	var rotatedJWKS struct {
		Keys []struct {
			KID string `json:"kid"`
		} `json:"keys"`
	}
	if err := json.UnmarshalRead(rotatedResp.Body, &rotatedJWKS); err != nil || len(rotatedJWKS.Keys) != 1 || rotatedJWKS.Keys[0].KID == "" || rotatedJWKS.Keys[0].KID == "test" {
		t.Fatalf("unexpected rotated JWKS: err=%v jwks=%+v", err, rotatedJWKS)
	}
}
