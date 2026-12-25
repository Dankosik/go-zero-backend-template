//go:build integration

package authentication_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/browser-confirm"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
)

const (
	origin  = "https://app.example.com"
	account = "217485ff-fde7-47a5-b473-b9a91a1eb971"
	session = "/auth/session"
	confirm = "/v1/confirm"
	logout  = "/auth/logout"
	sso     = "/auth/logout/sso"
)

type fixture struct {
	pool *pgxpool.Pool
	idp  *identitytest.Provider
	cfg  browser.Config
	api  http.Handler
}

func TestAuthentication(t *testing.T) {
	t.Setenv("P15_DATABASE_URL", pgtest.Start(t).AdminDSN("postgres"))
	t.Run("BrowserTelemetryDistinguishesDenialOutageRecoveryAndFailedRevocation", testBrowserTelemetryDistinguishesDenialOutageRecoveryAndFailedRevocation)
	t.Run("SessionProtectionReplacementAndRevocation", testSessionProtectionReplacementAndRevocation)
	t.Run("SessionTableRejectsUnrelatedRole", testSessionTableRejectsUnrelatedRole)
	t.Run("PruneSkipsLockedRowsAndDeletesInBatches", testPruneSkipsLockedRowsAndDeletesInBatches)
	t.Run("ReadyRequiresEveryBrowserPrivilege", testReadyRequiresEveryBrowserPrivilege)
	t.Run("RefreshSingleSenderAndLogout", testRefreshSingleSenderAndLogout)
	t.Run("RefreshConcurrentClaimRace", testRefreshConcurrentClaimRace)
	t.Run("RefreshBeforeSend", testRefreshBeforeSend)
	t.Run("RefreshSurvivesCallerCancellationAfterClaim", testRefreshSurvivesCallerCancellationAfterClaim)
	t.Run("RefreshFallbackRechecksTrust", testRefreshFallbackRechecksTrust)
	t.Run("RefreshAfterSigningKeyRetirement", testRefreshAfterSigningKeyRetirement)
	t.Run("RefreshProviderFailures", testRefreshProviderFailures)
	t.Run("RefreshRejectsChangedGrants", testRefreshRejectsChangedGrants)
	t.Run("RefreshBeforeSendReturnsInvalidWhenSessionRevoked", testRefreshBeforeSendReturnsInvalidWhenSessionRevoked)
	t.Run("RefreshLeaseCoversInBudgetExchangeAndFinish", testRefreshLeaseCoversInBudgetExchangeAndFinish)
	t.Run("RefreshRecoversDroppedCommitResponse", testRefreshRecoversDroppedCommitResponse)
	t.Run("RefreshPreSendFallbackWhileAccessTokenValid", testRefreshPreSendFallbackWhileAccessTokenValid)
	t.Run("CallbackBindsOneAttemptToOneBrowser", testCallbackBindsOneAttemptToOneBrowser)
	t.Run("CallbackRejectsNonBearerTokenType", testCallbackRejectsNonBearerTokenType)
	t.Run("NewLoginSupersedesOutstandingBrowserAttempt", testNewLoginSupersedesOutstandingBrowserAttempt)
	t.Run("NewLoginSupersedesCallbackDuringAccountLookup", testNewLoginSupersedesCallbackDuringAccountLookup)
	t.Run("ConcurrentCallbacksConsumeCodeOnceAcrossReplicas", testConcurrentCallbacksConsumeCodeOnceAcrossReplicas)
	t.Run("StaleTabCannotReplaceNewSession", testStaleTabCannotReplaceNewSession)
	t.Run("SessionRechecksEmployeeMapping", testSessionRechecksEmployeeMapping)
	t.Run("BrowserWriteRequiresUnambiguousCredentialsOriginAndSessionCSRF", testBrowserWriteRequiresUnambiguousCredentialsOriginAndSessionCSRF)
	t.Run("CallbackReturns503OnProviderOrAccountLookupOutage", testCallbackReturns503OnProviderOrAccountLookupOutage)
	t.Run("Browser503ClosesUnreadRequestBodyOverTCP", testBrowser503ClosesUnreadRequestBodyOverTCP)
	t.Run("BrowserRouteReturnsWithout503OrUnavailableLogOnCanceledContext", testBrowserRouteReturnsWithout503OrUnavailableLogOnCanceledContext)
	t.Run("StoredSessionsProtectCredentialsAcrossKeyRotation", testStoredSessionsProtectCredentialsAcrossKeyRotation)
	t.Run("IdleAndAbsoluteExpiryAndSelectiveCleanup", testIdleAndAbsoluteExpiryAndSelectiveCleanup)
	t.Run("LocalLogoutSurvivesUnavailableProviderAndStoreRecovery", testLocalLogoutSurvivesUnavailableProviderAndStoreRecovery)
	t.Run("LoginSucceedsAfterPriorSessionPrunedOrRevoked", testLoginSucceedsAfterPriorSessionPrunedOrRevoked)
	t.Run("SSOReturnIsBoundAndSingleUseAfterImmediateLocalLogout", testSSOReturnIsBoundAndSingleUseAfterImmediateLocalLogout)
	t.Run("InvalidBackchannelLogoutCannotChangeASession", testInvalidBackchannelLogoutCannotChangeASession)
	t.Run("BackchannelRevokesOnlyMatchingSessionsEvenOnRetry", testBackchannelRevokesOnlyMatchingSessionsEvenOnRetry)
	t.Run("BackchannelRevokesConcurrentSameSIDRelogin", testBackchannelRevokesConcurrentSameSIDRelogin)
	t.Run("LocalLogoutInvalidatesInFlightBrowserCallback", testLocalLogoutInvalidatesInFlightBrowserCallback)
	t.Run("ConcurrentLogoutAndCallbackSerializeWithoutDeadlock", testConcurrentLogoutAndCallbackSerializeWithoutDeadlock)
	t.Run("LocalLogoutRevocationTelemetryDistinguishesTimeoutFromCancel", testLocalLogoutRevocationTelemetryDistinguishesTimeoutFromCancel)
	t.Run("RevokeAuthEscapesSpecialClientSecret", testRevokeAuthEscapesSpecialClientSecret)
	t.Run("LogoutRejectsAmbiguousCredentials", testLogoutRejectsAmbiguousCredentials)
	t.Run("BackchannelLogoutReturns503WhenJWKSUnavailable", testBackchannelLogoutReturns503WhenJWKSUnavailable)
	t.Run("BackchannelBodyTimeoutReturns408", testBackchannelBodyTimeoutReturns408)
}

func setup(t *testing.T) *fixture {
	t.Helper()
	pool := identitytest.Pool(t)
	identitytest.Apply(t, pool,
		"internal/platform/identity/browser/schema.sql",
		"internal/platform/identity/browser/attempts.sql",
		"examples/browser-confirm/migrations/00001_browser_confirm.sql")
	idp := identitytest.New(t, "invitations-web", "invitations-api", "invitations.write")
	f := &fixture{pool: pool, idp: idp, cfg: browser.Config{
		Origin: origin, ClientID: "invitations-web", Audience: "invitations-api",
		Scope: "invitations.write", ClientSecret: identitytest.Secret, Now: idp.Now,
		Keys: map[string][]byte{"v1": bytes.Repeat([]byte{1}, 32)}, ActiveKey: "v1",
		AttemptTTL: time.Minute, IdleTTL: 15 * time.Minute, AbsoluteTTL: time.Hour,
		RefreshTimeout: time.Second, RefreshBefore: 10 * time.Second,
	}}
	f.exec(t, "INSERT INTO employees(account_id,issuer,subject) VALUES ($1,$2,'employee')", account, idp.Issuer)
	f.api = f.replica(t)
	return f
}

func (f *fixture) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := f.pool.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) count(t *testing.T, sql string, want int) {
	t.Helper()
	var got int
	if err := f.pool.QueryRow(t.Context(), sql).Scan(&got); err != nil || got != want {
		t.Fatalf("%s returned %d, want %d (%v)", sql, got, want, err)
	}
}

func (f *fixture) trust(t *testing.T) *identity.Trust {
	t.Helper()
	trust, err := identity.NewTrust(identity.Config{
		Issuer: f.idp.Issuer, Roots: f.idp.Roots, MaxAge: time.Minute,
		RefreshInterval: time.Second, Timeout: time.Second, MaxBytes: 65536, Now: f.idp.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	return trust
}

func (f *fixture) replica(t *testing.T) http.Handler {
	t.Helper()
	c := local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8080",
		TimeoutMillis: 2000, MaxBytes: 65536, MaxConcurrent: 8,
	}
	server, err := browserconfirm.New(c, f.cfg, f.trust(t), f.pool)
	if err != nil {
		t.Fatal(err)
	}
	router, err := rest.NewServerless(server.Routes)
	if err != nil {
		t.Fatal(err)
	}
	return http.HandlerFunc(router.Serve)
}

func get(path string, cookies ...*http.Cookie) *http.Request {
	if strings.HasPrefix(path, "/") {
		path = origin + path
	}
	r := httptest.NewRequest(http.MethodGet, path, http.NoBody)
	r.RequestURI = r.URL.RequestURI()
	for _, c := range cookies {
		r.AddCookie(c)
	}
	return r
}

func post(path string, cookie *http.Cookie, csrf, body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, origin+path, strings.NewReader(body))
	r.RequestURI = r.URL.RequestURI()
	r.Header.Set("Origin", origin)
	r.Header.Set("Sec-Fetch-Site", "same-origin")
	if cookie != nil {
		r.AddCookie(cookie)
	}
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	if csrf != "" {
		r.Header.Set("X-Csrf-Token", csrf)
	}
	return r
}

func send(api http.Handler, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	api.ServeHTTP(w, r)
	return w
}

func expect(t *testing.T, api http.Handler, r *http.Request, status int) *httptest.ResponseRecorder {
	t.Helper()
	w := send(api, r)
	if w.Code != status {
		t.Fatalf("%s %s returned %d, want %d", r.Method, r.URL.Path, w.Code, status)
	}
	if strings.HasPrefix(r.URL.Path, "/auth/") && w.Header().Get("Cache-Control") != "no-store" {
		t.Errorf("cacheable authentication response for %s", r.URL.Path)
	}
	if r.URL.Path == "/auth/callback" && w.Header().Get("Referrer-Policy") != "no-referrer" {
		t.Error("callback did not suppress referrers")
	}
	if status >= 400 {
		var problem struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
			Title  string `json:"title"`
		}
		if w.Header().Get("Content-Type") != "application/problem+json" || w.Header().Get("Location") != "" ||
			json.Unmarshal(w.Body.Bytes(), &problem, json.RejectUnknownMembers(true)) != nil ||
			problem.Status != status || problem.Code == "" || problem.Title == "" {
			t.Errorf("expected a safe problem for %s", r.URL.Path)
		}
		if status == http.StatusServiceUnavailable {
			wantCode := "dependency_unavailable"
			if r.URL.Path == "/readyz" {
				wantCode = "unavailable"
			}
			if problem.Code != wantCode {
				t.Errorf("%s %s returned problem code %q, want %q", r.Method, r.URL.Path, problem.Code, wantCode)
			}
		}
		for _, c := range w.Result().Cookies() {
			if c.Name == "__Host-session" && c.Value != "" {
				t.Fatal("failure issued a session")
			}
		}
	}
	return w
}

func parse(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal("invalid redirect")
	}
	return u
}

func change(t *testing.T, raw, key, value string) string {
	u := parse(t, raw)
	q := u.Query()
	q.Set(key, value)
	u.RawQuery = q.Encode()
	return u.String()
}

func cookie(t *testing.T, w *httptest.ResponseRecorder, mode http.SameSite) *http.Cookie {
	t.Helper()
	for _, c := range w.Result().Cookies() {
		if c.SameSite != mode || c.Value == "" {
			continue
		}
		if !c.HttpOnly || !c.Secure || c.Path != "/" || c.Domain != "" ||
			mode == http.SameSiteStrictMode && c.Name != "__Host-session" ||
			mode == http.SameSiteLaxMode && (c.MaxAge <= 0 || c.MaxAge > 60) {
			t.Fatal("incorrect cookie attributes")
		}
		return c
	}
	t.Fatal("missing authentication cookie")
	return nil
}

func begin(t *testing.T, api http.Handler, cookies ...*http.Cookie) (string, *http.Cookie) {
	t.Helper()
	w := expect(t, api, get("/auth/login", cookies...), 302)
	location := w.Header().Get("Location")
	q := parse(t, location).Query()
	if q.Get("redirect_uri") != origin+"/auth/callback" || q.Get("scope") != "openid invitations.write" {
		t.Fatal("unexpected callback or scopes")
	}
	return location, cookie(t, w, http.SameSiteLaxMode)
}

func (f *fixture) login(t *testing.T, sid string, cookies ...*http.Cookie) *http.Cookie {
	t.Helper()
	location, binding := begin(t, f.api, cookies...)
	callback := f.idp.Authorize(t, location, "employee", sid)
	w := expect(t, f.api, get(callback, append(cookies, binding)...), 303)
	if w.Header().Get("Location") != "/" {
		t.Fatal("callback did not redirect to a clean application URL")
	}
	return cookie(t, w, http.SameSiteStrictMode)
}

func csrf(t *testing.T, api http.Handler, c *http.Cookie) string {
	t.Helper()
	w := expect(t, api, get(session, c), 200)
	var view struct {
		Account string `json:"accountId"`
		CSRF    string `json:"csrfToken"`
	}
	if json.Unmarshal(w.Body.Bytes(), &view, json.RejectUnknownMembers(true)) != nil || view.Account != account || view.CSRF == "" {
		t.Fatal("expected the linked account and its CSRF token")
	}
	return view.CSRF
}

func cleanupContext(t testing.TB) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
}

type authEvent struct {
	Action  string
	Outcome string
}

func authEvents(t *testing.T, raw string) []authEvent {
	t.Helper()
	var events []authEvent
	for line := range strings.Lines(raw) {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		var entry struct {
			Content string `json:"content"`
			Action  string `json:"action"`
			Outcome string `json:"outcome"`
		}
		if err := json.Unmarshal([]byte(trimmed), &entry); err != nil {
			t.Fatalf("invalid structured log line %q: %v", trimmed, err)
		}
		if entry.Content == "browser authentication" {
			events = append(events, authEvent{Action: entry.Action, Outcome: entry.Outcome})
		}
	}
	return events
}

type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func awaitLockWaiters(t *testing.T, q rowQuerier, label string, want int, query string, args ...any) {
	t.Helper()
	waitCtx, waitCancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer waitCancel()
	pending := errors.New("lock waiter not yet observed")
	var observed int
	_, err := backoff.Retry(waitCtx, func() (struct{}, error) {
		if err := q.QueryRow(waitCtx, query, args...).Scan(&observed); err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		if observed >= want {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(5*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("timed out waiting for %s (saw %d, want >= %d): %v", label, observed, want, err)
	}
}

func pausedLookupHandler(t *testing.T, f *fixture, accountID uuid.UUID) (http.Handler, <-chan struct{}, func()) {
	t.Helper()
	started := make(chan struct{})
	resume := make(chan struct{})
	signalStarted := sync.OnceFunc(func() { close(started) })
	unblock := sync.OnceFunc(func() { close(resume) })
	paused, err := browser.New(f.cfg, f.trust(t), f.pool, func(ctx context.Context, _ browser.AccountQuery) (uuid.UUID, error) {
		signalStarted()
		select {
		case <-ctx.Done():
			return uuid.Nil(), ctx.Err()
		case <-resume:
			return accountID, nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	s, err := web.New("paused", local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxConcurrent: 4, MaxBytes: 4096}, nil)
	if err != nil {
		t.Fatal(err)
	}
	paused.Register(s.Routes)
	router, err := rest.NewServerless(s.Routes)
	if err != nil {
		t.Fatal(err)
	}
	return http.HandlerFunc(router.Serve), started, unblock
}
