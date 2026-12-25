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
	"strconv"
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

type chrome func(device, action, arg string) map[string]string

type fetchOptions struct {
	Method  string            `json:"method,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    string            `json:"body,omitempty"`
}

type fetchResponse struct {
	Status int    `json:"status"`
	Body   string `json:"body"`
}

func open(t *testing.T, k *realm, account string) chrome {
	t.Helper()
	rootCtx, rootCancel := context.WithTimeout(context.Background(), 3*time.Minute)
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

	var (
		seenMu sync.Mutex
		seen   []string
	)
	recordRequest := func(ev any) {
		e, ok := ev.(*network.EventRequestWillBeSent)
		if !ok || e.Request == nil {
			return
		}
		seenMu.Lock()
		seen = append(seen, e.Request.URL)
		if e.Request.URLFragment != "" {
			seen = append(seen, e.Request.URL+e.Request.URLFragment)
		}
		seenMu.Unlock()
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
	pages := []context.Context{newDevice(), newDevice()}

	return func(device, action, arg string) map[string]string {
		t.Helper()
		idx, err := strconv.Atoi(device)
		if err != nil || idx < 0 || idx >= len(pages) {
			t.Fatalf("Chrome %s: invalid device %q", action, device)
		}
		ctx, cancel := context.WithTimeout(pages[idx], actionTimeout)
		defer cancel()

		reply := runChromeAction(t, ctx, k, account, action, arg)

		html, err := chromedp.Run(ctx, chromedp.Evaluate[string](`document.documentElement ? document.documentElement.outerHTML : ""`))
		check(t, err)
		if jwtRe.MatchString(html) {
			t.Fatalf("Chrome %s: JWT exposed in document HTML", action)
		}
		seenMu.Lock()
		leakedURL := slices.ContainsFunc(seen, jwtRe.MatchString)
		seenMu.Unlock()
		if leakedURL {
			t.Fatalf("Chrome %s: JWT exposed in browser request URL", action)
		}
		return reply
	}
}

func runChromeAction(t *testing.T, ctx context.Context, k *realm, account, action, arg string) map[string]string {
	t.Helper()
	switch action {
	case "anonymous":
		check(t, chromedp.Do(ctx, chromedp.Navigate(k.origin)))
		fetchJSON(t, ctx, "/auth/session", http.StatusUnauthorized, fetchOptions{})
	case "other":
		check(t, chromedp.Do(ctx, chromedp.Navigate(arg)))
		loc := waitLocation(t, ctx, action, func(u string) bool {
			return strings.HasPrefix(u, k.origin+"/other?")
		})
		parsed, err := url.Parse(loc)
		check(t, err)
		query, err := url.ParseQuery(parsed.RawQuery)
		check(t, err)
		reply := make(map[string]string, len(query))
		for key, values := range query {
			if len(values) > 0 {
				reply[key] = values[0]
			}
		}
		return reply
	case "login", "silent":
		check(t, chromedp.Do(ctx, chromedp.Navigate(k.origin+"/auth/login")))
		if action == "login" {
			check(t, chromedp.Do(ctx,
				chromedp.WaitVisible(chromedp.ID("username")),
				chromedp.WaitVisible(chromedp.ID("password")),
				chromedp.WaitVisible(chromedp.ID("kc-login")),
			))
			loc, err := chromedp.Run(ctx, chromedp.Location())
			check(t, err)
			if !strings.HasPrefix(loc, k.URL+"/realms/p15/") {
				t.Fatal("Chrome login: unexpected provider URL")
			}
			binding, ok := originCookie(t, ctx, k.origin, bindingCookie)
			if !ok || !binding.Secure || !binding.HTTPOnly || binding.SameSite != network.CookieSameSiteLax {
				t.Fatalf("Chrome login: invalid %s cookie", bindingCookie)
			}
			check(t, chromedp.Do(ctx,
				chromedp.Clear(chromedp.ID("username")),
				chromedp.SendKeys(chromedp.ID("username"), "alex"),
				chromedp.Clear(chromedp.ID("password")),
				chromedp.SendKeys(chromedp.ID("password"), k.password),
				chromedp.Click(chromedp.ID("kc-login")),
			))
		}
		waitLocation(t, ctx, action, func(u string) bool { return u == k.origin+"/" })
		c, ok := originCookie(t, ctx, k.origin, sessionCookie)
		if !ok || !c.Secure || !c.HTTPOnly || c.SameSite != network.CookieSameSiteStrict ||
			c.Path != "/" || c.Domain != "host.docker.internal" {
			t.Fatalf("Chrome %s: invalid %s cookie", action, sessionCookie)
		}
		docCookie, err := chromedp.Run(ctx, chromedp.Evaluate[string]("document.cookie"))
		check(t, err)
		if strings.Contains(docCookie, sessionCookie) {
			t.Fatalf("Chrome %s: %s visible to document.cookie", action, sessionCookie)
		}
		return map[string]string{"cookie": c.Value}
	case "write":
		data := fetchJSON(t, ctx, "/auth/session", http.StatusOK, fetchOptions{})
		if got, ok := data["accountId"].(string); !ok || got != account {
			t.Fatal("Chrome write: wrong accountId")
		}
		csrfToken, ok := data["csrfToken"].(string)
		if !ok || csrfToken == "" {
			t.Fatal("Chrome write: missing csrfToken")
		}
		headers := map[string]string{"Content-Type": "application/json"}
		body := `{"value":5}`
		fetchJSON(t, ctx, "/v1/confirm", http.StatusForbidden, fetchOptions{Method: http.MethodPost, Headers: headers, Body: body})
		headers["X-CSRF-Token"] = csrfToken
		result := fetchJSON(t, ctx, "/v1/confirm", http.StatusOK, fetchOptions{Method: http.MethodPost, Headers: headers, Body: body})
		if len(result) != 2 || result["accountId"] != account || result["value"] != float64(5) {
			t.Fatal("Chrome write: unexpected confirm result")
		}
	case "local":
		fetchJSON(t, ctx, "/auth/logout", http.StatusNoContent, fetchOptions{Method: http.MethodPost})
		if _, ok := originCookie(t, ctx, k.origin, sessionCookie); ok {
			t.Fatalf("Chrome local: %s still present after logout", sessionCookie)
		}
		fetchJSON(t, ctx, "/auth/session", http.StatusUnauthorized, fetchOptions{})
	case "interrupt", "sso":
		check(t, chromedp.Do(ctx,
			chromedp.Click(chromedp.ID("sso")),
			chromedp.WaitVisible(chromedp.ID("kc-logout")),
		))
		loc, err := chromedp.Run(ctx, chromedp.Location())
		check(t, err)
		if !strings.HasPrefix(loc, k.URL+"/realms/p15/") {
			t.Fatalf("Chrome %s: unexpected provider logout URL", action)
		}
		if strings.Contains(loc, "id_token_hint") {
			t.Fatalf("Chrome %s: id_token_hint present in logout URL", action)
		}
		if _, ok := originCookie(t, ctx, k.origin, sessionCookie); ok {
			t.Fatalf("Chrome %s: %s still present during SSO logout", action, sessionCookie)
		}
		if action == "sso" {
			check(t, chromedp.Do(ctx, chromedp.Click(chromedp.ID("kc-logout"))))
			waitLocation(t, ctx, action, func(u string) bool { return u == k.origin+"/" })
		} else {
			resp, err := chromedp.RunResponse(ctx, chromedp.Navigate(k.origin+"/auth/signed-out?state=wrong"))
			check(t, err)
			if resp == nil || resp.Status != http.StatusBadRequest {
				var status int64
				if resp != nil {
					status = resp.Status
				}
				t.Fatalf("Chrome interrupt: signed-out HTTP %d, want %d", status, http.StatusBadRequest)
			}
			check(t, chromedp.Do(ctx, chromedp.Navigate(k.origin)))
		}
		fetchJSON(t, ctx, "/auth/session", http.StatusUnauthorized, fetchOptions{})
	default:
		t.Fatalf("Chrome: unknown action %q", action)
	}
	return map[string]string{}
}

func fetchJSON(t *testing.T, ctx context.Context, path string, wantStatus int, opts fetchOptions) map[string]any {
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
	if res.Body == "" {
		return nil
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(res.Body), &parsed); err != nil {
		t.Fatalf("Chrome fetch %s: invalid JSON response (%T)", path, err)
	}
	return parsed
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

func (k *realm) other(t *testing.T, run chrome, signedIn bool) *pair {
	t.Helper()
	cfg := oauth2.Config{
		ClientID: clientB, ClientSecret: k.secret[clientB], RedirectURL: k.origin + "/other", Scopes: []string{"openid", "read"},
		Endpoint: oauth2.Endpoint{AuthURL: k.URL + oidcPath + "/auth", TokenURL: k.URL + oidcPath + "/token", AuthStyle: oauth2.AuthStyleInHeader},
	}
	state, verifier := rand.Text(), oauth2.GenerateVerifier()
	address := cfg.AuthCodeURL(state, oauth2.S256ChallengeOption(verifier), oauth2.SetAuthURLParam("prompt", "none"))
	result := run("0", "other", address)
	if result["state"] != state {
		t.Fatal("wrong state for second client")
	}
	if !signedIn {
		if result["error"] != "login_required" {
			t.Fatal("silent sign-in still possible after SSO logout")
		}
		return nil
	}
	ctx := context.WithValue(t.Context(), oauth2.HTTPClient, k.Client())
	token, err := cfg.Exchange(ctx, result["code"], oauth2.VerifierOption(verifier))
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
