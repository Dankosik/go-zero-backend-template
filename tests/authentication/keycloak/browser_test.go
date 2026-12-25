//go:build keycloak

package keycloak_test

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	cdpbrowser "github.com/chromedp/cdproto/browser"
	"github.com/chromedp/cdproto/cdp"
	"github.com/chromedp/cdproto/network"
	"github.com/chromedp/chromedp"
	"golang.org/x/oauth2"
)

const (
	sessionCookie = "__Host-session"
	bindingCookie = "__Host-authorization"
	actionTimeout = 10 * time.Second
)

var (
	jwtRe         = regexp.MustCompile(`eyJ[\w-]+\.[\w-]+\.[\w-]+`)
	errWaitingURL = errors.New("waiting for URL")
)

type fetchOptions struct {
	Method  string            `json:"method,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    string            `json:"body,omitempty"`
}

type fetchResponse struct {
	Status int    `json:"status"`
	Body   string `json:"body"`
}

type sessionView struct {
	AccountID string `json:"accountId"`
	CSRFToken string `json:"csrfToken"`
}

type confirmResult struct {
	AccountID string `json:"accountId"`
	Value     int    `json:"value"`
}

type browserDriver struct {
	realm   *realm
	account string
	pages   []context.Context
	seenMu  sync.Mutex
	seen    []string
}

func openBrowser(t *testing.T, k *realm, account string) *browserDriver {
	t.Helper()
	rootCtx, rootCancel := context.WithTimeout(context.WithoutCancel(t.Context()), 3*time.Minute)
	t.Cleanup(rootCancel)

	opts := append(slices.Clone(chromedp.DefaultExecAllocatorOptions[:]),
		chromedp.Flag("no-proxy-server", true),
		chromedp.Flag("host-resolver-rules", "MAP host.docker.internal 127.0.0.1"),
		chromedp.Flag("ignore-certificate-errors-spki-list", k.pin),
	)
	allocCtx, allocCancel := chromedp.NewExecAllocator(rootCtx, opts...)
	t.Cleanup(allocCancel)

	browserCtx, browserCancel := chromedp.NewContext(allocCtx)
	t.Cleanup(browserCancel)

	ver, err := chromedp.CallBrowser(browserCtx, cdpbrowser.GetVersion, cdp.Empty{})
	check(t, err)
	t.Log("Chrome", ver.Product)

	d := &browserDriver{realm: k, account: account}
	recordRequest := func(ev any) {
		e, ok := ev.(*network.EventRequestWillBeSent)
		if !ok || e.Request == nil {
			return
		}
		d.seenMu.Lock()
		d.seen = append(d.seen, e.Request.URL)
		if e.Request.URLFragment != "" {
			d.seen = append(d.seen, e.Request.URL+e.Request.URLFragment)
		}
		d.seenMu.Unlock()
	}

	newDevice := func() context.Context {
		tabCtx, tabCancel := chromedp.NewContext(browserCtx,
			chromedp.WithNewBrowserContext(),
			chromedp.WithListener(recordRequest),
		)
		t.Cleanup(tabCancel)
		_, err := chromedp.Call(tabCtx, network.Enable, network.EnableParams{})
		check(t, err)
		return tabCtx
	}
	d.pages = []context.Context{newDevice(), newDevice()}
	return d
}

func (d *browserDriver) run(t *testing.T, device int, action string, fn func(context.Context)) {
	t.Helper()
	if device < 0 || device >= len(d.pages) {
		t.Fatalf("Chrome %s: invalid device %d", action, device)
	}
	ctx, cancel := context.WithTimeout(d.pages[device], actionTimeout)
	defer cancel()

	fn(ctx)

	html, err := chromedp.Run(ctx, chromedp.Evaluate[string](`document.documentElement ? document.documentElement.outerHTML : ""`))
	check(t, err)
	if jwtRe.MatchString(html) {
		t.Fatalf("Chrome %s: JWT exposed in document HTML", action)
	}
	d.seenMu.Lock()
	leakedURL := slices.ContainsFunc(d.seen, jwtRe.MatchString)
	d.seenMu.Unlock()
	if leakedURL {
		t.Fatalf("Chrome %s: JWT exposed in browser request URL", action)
	}
}

func (d *browserDriver) anonymous(t *testing.T, device int) {
	t.Helper()
	d.run(t, device, "anonymous", func(ctx context.Context) {
		check(t, chromedp.Do(ctx, chromedp.Navigate(d.realm.origin)))
		fetchStatus(t, ctx, "/auth/session", http.StatusUnauthorized, fetchOptions{})
	})
}

func (d *browserDriver) navigateOther(t *testing.T, device int, address string) url.Values {
	t.Helper()
	var query url.Values
	d.run(t, device, "other", func(ctx context.Context) {
		check(t, chromedp.Do(ctx, chromedp.Navigate(address)))
		loc := waitLocation(t, ctx, "other", func(u string) bool {
			return strings.HasPrefix(u, d.realm.origin+"/other?")
		})
		parsed, err := url.Parse(loc)
		check(t, err)
		query, err = url.ParseQuery(parsed.RawQuery)
		check(t, err)
	})
	return query
}

func (d *browserDriver) login(t *testing.T, device int) string {
	t.Helper()
	return d.authenticate(t, device, false)
}

func (d *browserDriver) silentLogin(t *testing.T, device int) string {
	t.Helper()
	return d.authenticate(t, device, true)
}

func (d *browserDriver) authenticate(t *testing.T, device int, silent bool) string {
	t.Helper()
	action := "login"
	if silent {
		action = "silent"
	}
	var sessionVal string
	d.run(t, device, action, func(ctx context.Context) {
		check(t, chromedp.Do(ctx, chromedp.Navigate(d.realm.origin+"/auth/login")))
		if !silent {
			check(t, chromedp.Do(ctx,
				chromedp.WaitVisible(chromedp.ID("username")),
				chromedp.WaitVisible(chromedp.ID("password")),
				chromedp.WaitVisible(chromedp.ID("kc-login")),
			))
			loc, err := chromedp.Run(ctx, chromedp.Location())
			check(t, err)
			if !strings.HasPrefix(loc, d.realm.URL+"/realms/p15/") {
				t.Fatal("Chrome login: unexpected provider URL")
			}
			binding, ok := originCookie(t, ctx, d.realm.origin, bindingCookie)
			if !ok || !binding.Secure || !binding.HTTPOnly || binding.SameSite != network.CookieSameSiteLax {
				t.Fatalf("Chrome login: invalid %s cookie", bindingCookie)
			}
			check(t, chromedp.Do(ctx,
				chromedp.Clear(chromedp.ID("username")),
				chromedp.SendKeys(chromedp.ID("username"), "alex"),
				chromedp.Clear(chromedp.ID("password")),
				chromedp.SendKeys(chromedp.ID("password"), d.realm.password),
				chromedp.Click(chromedp.ID("kc-login")),
			))
		}
		waitLocation(t, ctx, action, func(u string) bool { return u == d.realm.origin+"/" })
		c, ok := originCookie(t, ctx, d.realm.origin, sessionCookie)
		if !ok || !c.Secure || !c.HTTPOnly || c.SameSite != network.CookieSameSiteStrict ||
			c.Path != "/" || c.Domain != "host.docker.internal" {
			t.Fatalf("Chrome %s: invalid %s cookie", action, sessionCookie)
		}
		docCookie, err := chromedp.Run(ctx, chromedp.Evaluate[string]("document.cookie"))
		check(t, err)
		if strings.Contains(docCookie, sessionCookie) {
			t.Fatalf("Chrome %s: %s visible to document.cookie", action, sessionCookie)
		}
		sessionVal = c.Value
	})
	return sessionVal
}

func (d *browserDriver) confirmWrite(t *testing.T, device int) {
	t.Helper()
	d.run(t, device, "write", func(ctx context.Context) {
		data := fetchJSON[sessionView](t, ctx, "/auth/session", http.StatusOK, fetchOptions{})
		if data.AccountID != d.account {
			t.Fatal("Chrome write: wrong accountId")
		}
		if data.CSRFToken == "" {
			t.Fatal("Chrome write: missing csrfToken")
		}
		headers := map[string]string{"Content-Type": "application/json"}
		body := `{"value":5}`
		fetchStatus(t, ctx, "/v1/confirm", http.StatusForbidden, fetchOptions{Method: http.MethodPost, Headers: headers, Body: body})
		headers["X-CSRF-Token"] = data.CSRFToken
		result := fetchJSON[confirmResult](t, ctx, "/v1/confirm", http.StatusOK, fetchOptions{Method: http.MethodPost, Headers: headers, Body: body})
		if result.AccountID != d.account || result.Value != 5 {
			t.Fatal("Chrome write: unexpected confirm result")
		}
	})
}

func (d *browserDriver) localLogout(t *testing.T, device int) {
	t.Helper()
	d.run(t, device, "local", func(ctx context.Context) {
		fetchStatus(t, ctx, "/auth/logout", http.StatusNoContent, fetchOptions{Method: http.MethodPost})
		if _, ok := originCookie(t, ctx, d.realm.origin, sessionCookie); ok {
			t.Fatalf("Chrome local: %s still present after logout", sessionCookie)
		}
		fetchStatus(t, ctx, "/auth/session", http.StatusUnauthorized, fetchOptions{})
	})
}

func (d *browserDriver) interruptSSOLogout(t *testing.T, device int) {
	t.Helper()
	d.runSSOLogout(t, device, false)
}

func (d *browserDriver) ssoLogout(t *testing.T, device int) {
	t.Helper()
	d.runSSOLogout(t, device, true)
}

func (d *browserDriver) runSSOLogout(t *testing.T, device int, complete bool) {
	t.Helper()
	action := "interrupt"
	if complete {
		action = "sso"
	}
	d.run(t, device, action, func(ctx context.Context) {
		check(t, chromedp.Do(ctx,
			chromedp.Click(chromedp.ID("sso")),
			chromedp.WaitVisible(chromedp.ID("kc-logout")),
		))
		loc, err := chromedp.Run(ctx, chromedp.Location())
		check(t, err)
		if !strings.HasPrefix(loc, d.realm.URL+"/realms/p15/") {
			t.Fatalf("Chrome %s: unexpected provider logout URL", action)
		}
		if strings.Contains(loc, "id_token_hint") {
			t.Fatalf("Chrome %s: id_token_hint present in logout URL", action)
		}
		if _, ok := originCookie(t, ctx, d.realm.origin, sessionCookie); ok {
			t.Fatalf("Chrome %s: %s still present during SSO logout", action, sessionCookie)
		}
		if complete {
			check(t, chromedp.Do(ctx, chromedp.Click(chromedp.ID("kc-logout"))))
			waitLocation(t, ctx, action, func(u string) bool { return u == d.realm.origin+"/" })
		} else {
			resp, err := chromedp.RunResponse(ctx, chromedp.Navigate(d.realm.origin+"/auth/signed-out?state=wrong"))
			check(t, err)
			if resp == nil || resp.Status != http.StatusBadRequest {
				var status int64
				if resp != nil {
					status = resp.Status
				}
				t.Fatalf("Chrome interrupt: signed-out HTTP %d, want %d", status, http.StatusBadRequest)
			}
			check(t, chromedp.Do(ctx, chromedp.Navigate(d.realm.origin)))
		}
		fetchStatus(t, ctx, "/auth/session", http.StatusUnauthorized, fetchOptions{})
	})
}

func fetchRaw(t *testing.T, ctx context.Context, path string, wantStatus int, opts fetchOptions) string {
	t.Helper()
	pathJSON, err := json.Marshal(path)
	check(t, err)
	optsJSON, err := json.Marshal(opts)
	check(t, err)
	expr := `(async (path, options) => {
		const response = await window.fetch(path, options)
		return {status: response.status, body: await response.text()}
	})(` + string(pathJSON) + `, ` + string(optsJSON) + `)`
	res, err := chromedp.Run(ctx, chromedp.Evaluate[fetchResponse](expr, chromedp.EvalAwaitPromise))
	check(t, err)
	if jwtRe.MatchString(res.Body) {
		t.Fatalf("Chrome fetch %s: JWT exposed in response body", path)
	}
	if res.Status != wantStatus {
		t.Fatalf("Chrome fetch %s: HTTP %d, want %d", path, res.Status, wantStatus)
	}
	return res.Body
}

func fetchStatus(t *testing.T, ctx context.Context, path string, wantStatus int, opts fetchOptions) {
	t.Helper()
	body := fetchRaw(t, ctx, path, wantStatus, opts)
	if body == "" {
		return
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		t.Fatalf("Chrome fetch %s: invalid JSON response (%T)", path, err)
	}
}

func fetchJSON[T any](t *testing.T, ctx context.Context, path string, wantStatus int, opts fetchOptions) T {
	t.Helper()
	body := fetchRaw(t, ctx, path, wantStatus, opts)
	var out T
	if err := json.Unmarshal([]byte(body), &out, json.RejectUnknownMembers(true)); err != nil {
		t.Fatalf("Chrome fetch %s: invalid JSON response (%T)", path, err)
	}
	return out
}

func originCookie(t *testing.T, ctx context.Context, origin, name string) (*network.Cookie, bool) {
	t.Helper()
	res, err := chromedp.Call(ctx, network.GetCookies, network.GetCookiesParams{URLs: []string{origin}})
	check(t, err)
	for _, c := range res.Cookies {
		if c.Name == name {
			return c, true
		}
	}
	return nil, false
}

func waitLocation(t *testing.T, ctx context.Context, action string, match func(string) bool) string {
	t.Helper()
	loc, err := backoff.Retry(ctx, func() (string, error) {
		got, err := chromedp.Run(ctx, chromedp.Location())
		if err != nil {
			if ctx.Err() != nil {
				return "", backoff.Permanent(err)
			}
			return "", err
		}
		if !match(got) {
			return "", errWaitingURL
		}
		ready, err := chromedp.Run(ctx, chromedp.Evaluate[string]("document.readyState"))
		if err != nil {
			if ctx.Err() != nil {
				return "", backoff.Permanent(err)
			}
			return "", err
		}
		if ready != "complete" {
			return "", errWaitingURL
		}
		return got, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("Chrome %s: wait location (%T)", action, err)
	}
	return loc
}

func (k *realm) other(t *testing.T, browser *browserDriver, signedIn bool) *pair {
	t.Helper()
	cfg := oauth2.Config{
		ClientID: clientB, ClientSecret: k.secret[clientB], RedirectURL: k.origin + "/other", Scopes: []string{"openid", "read"},
		Endpoint: oauth2.Endpoint{AuthURL: k.URL + oidcPath + "/auth", TokenURL: k.URL + oidcPath + "/token", AuthStyle: oauth2.AuthStyleInHeader},
	}
	state, verifier := rand.Text(), oauth2.GenerateVerifier()
	address := cfg.AuthCodeURL(state, oauth2.S256ChallengeOption(verifier), oauth2.SetAuthURLParam("prompt", "none"))
	result := browser.navigateOther(t, 0, address)
	if result.Get("state") != state {
		t.Fatal("wrong state for second client")
	}
	if !signedIn {
		if result.Get("error") != "login_required" {
			t.Fatal("silent sign-in still possible after SSO logout")
		}
		return nil
	}
	ctx := context.WithValue(t.Context(), oauth2.HTTPClient, k.Client())
	token, err := cfg.Exchange(ctx, result.Get("code"), oauth2.VerifierOption(verifier))
	check(t, err)
	return &pair{Access: token.AccessToken, Refresh: token.RefreshToken}
}

func (k *realm) refresh(t *testing.T, client string, token *pair, valid bool) *pair {
	t.Helper()
	cfg := oauth2.Config{
		ClientID:     client,
		ClientSecret: k.secret[client],
		Endpoint:     oauth2.Endpoint{TokenURL: k.URL + oidcPath + "/token", AuthStyle: oauth2.AuthStyleInHeader},
	}
	ctx := context.WithValue(t.Context(), oauth2.HTTPClient, k.Client())
	refreshed, err := cfg.TokenSource(ctx, &oauth2.Token{RefreshToken: token.Refresh}).Token()
	if valid {
		if err != nil {
			if rErr, ok := errors.AsType[*oauth2.RetrieveError](err); ok && rErr.Response != nil {
				t.Fatalf("expected refresh rotation, HTTP %d", rErr.Response.StatusCode)
			}
			t.Fatalf("expected refresh rotation (%T)", err)
		}
		if refreshed.AccessToken == "" || refreshed.RefreshToken == "" || refreshed.RefreshToken == token.Refresh {
			t.Fatal("expected refresh rotation")
		}
		idToken, _ := refreshed.Extra("id_token").(string)
		return &pair{Access: refreshed.AccessToken, Refresh: refreshed.RefreshToken, ID: idToken}
	}
	if err == nil {
		t.Fatal("expected invalid_grant, HTTP 200")
	}
	rErr, ok := errors.AsType[*oauth2.RetrieveError](err)
	if !ok || rErr.Response == nil || rErr.Response.StatusCode != http.StatusBadRequest || rErr.ErrorCode != "invalid_grant" {
		if ok && rErr.Response != nil {
			t.Fatalf("expected invalid_grant, HTTP %d", rErr.Response.StatusCode)
		}
		t.Fatalf("expected invalid_grant (%T)", err)
	}
	return &pair{Error: rErr.ErrorCode}
}
