package identitytest_test

import (
	"crypto/tls"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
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

	discResp, err := client.Get(p.Issuer + "/.well-known/openid-configuration")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = discResp.Body.Close() }()
	var disc struct {
		Issuer string `json:"issuer"`
		JWKS   string `json:"jwks_uri"`
		Token  string `json:"token_endpoint"`
	}
	if err := json.UnmarshalRead(discResp.Body, &disc); err != nil || disc.Issuer != p.Issuer || disc.JWKS != p.JWKSURL() || disc.Token != p.TokenURL() {
		t.Fatalf("unexpected discovery: err=%v disc=%+v", err, disc)
	}

	jwksResp, err := client.Get(p.JWKSURL())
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
	if err := json.UnmarshalRead(tokResp.Body, &tokens); err != nil || tokens.Access == "" || tokens.ID == "" {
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

func TestProviderFailNextHandshakeAndConcurrentRotations(t *testing.T) {
	t.Parallel()
	p := identitytest.New(t, "web-client", "api-aud", "items.read")
	p.EnableTokenExchange("portal", "portal-secret", 30*time.Second, "rpc-aud")
	newClient := func() *http.Client {
		return &http.Client{
			Transport: &http.Transport{
				TLSClientConfig:   &tls.Config{RootCAs: p.Roots, MinVersion: tls.VersionTLS13},
				DisableKeepAlives: true,
			},
			Timeout: 5 * time.Second,
		}
	}

	client := newClient()
	p.FailNextHandshake(nil)
	if resp, err := client.Get(p.Issuer + "/protocol/openid-connect/certs"); err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected FailNextHandshake(nil) to fail the next TLS handshake")
	}
	okResp, err := client.Get(p.Issuer + "/protocol/openid-connect/certs")
	if err != nil {
		t.Fatalf("request after consumed FailNextHandshake(nil) failed: %v", err)
	}
	_ = okResp.Body.Close()

	var hookCalls atomic.Int32
	p.FailNextHandshake(func() { hookCalls.Add(1) })
	if resp, err := client.Get(p.Issuer + "/protocol/openid-connect/certs"); err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected FailNextHandshake(hook) to fail the next TLS handshake")
	}
	if got := hookCalls.Load(); got != 1 {
		t.Fatalf("FailNextHandshake hook calls = %d, want 1", got)
	}

	type pendingCode struct {
		code     string
		verifier string
	}
	const workers = 4
	const perWorker = 5
	batches := make([][]pendingCode, workers)
	for worker := range workers {
		batches[worker] = make([]pendingCode, perWorker)
		for i := range perWorker {
			verifier := oauth2.GenerateVerifier()
			challenge := oauth2.S256ChallengeFromVerifier(verifier)
			authURL := p.Issuer + "/protocol/openid-connect/auth?" + url.Values{
				"client_id":             {"web-client"},
				"response_type":         {"code"},
				"code_challenge_method": {"S256"},
				"code_challenge":        {challenge},
				"nonce":                 {fmt.Sprintf("n-%d-%d", worker, i)},
				"state":                 {"s1"},
				"redirect_uri":          {"https://app.test/cb"},
			}.Encode()
			cbURL, err := url.Parse(p.Authorize(t, authURL, fmt.Sprintf("user-%d", worker), fmt.Sprintf("sid-%d-%d", worker, i)))
			if err != nil {
				t.Fatal(err)
			}
			batches[worker][i] = pendingCode{code: cbURL.Query().Get("code"), verifier: verifier}
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	ctx := t.Context()
	for worker := range workers {
		batch := batches[worker]
		wg.Go(func() {
			hc := newClient()
			for _, item := range batch {
				form := url.Values{
					"grant_type":    {"authorization_code"},
					"code":          {item.code},
					"code_verifier": {item.verifier},
					"redirect_uri":  {"https://app.test/cb"},
				}
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.Issuer+"/protocol/openid-connect/token", strings.NewReader(form.Encode()))
				if err != nil {
					errCh <- err
					return
				}
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				req.SetBasicAuth("web-client", identitytest.Secret)
				resp, err := hc.Do(req)
				if err != nil {
					errCh <- err
					return
				}
				var tok identitytest.Tokens
				err = json.UnmarshalRead(resp.Body, &tok)
				_ = resp.Body.Close()
				if err != nil || resp.StatusCode != http.StatusOK || tok.Access == "" {
					errCh <- fmt.Errorf("code exchange failed: status=%d err=%w", resp.StatusCode, err)
					return
				}
				_ = p.Latest()
			}
		})
	}
	for range 3 {
		p.RetireSigningKey(t)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}
