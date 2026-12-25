# Application sign-in and API authentication

[Catalog](../README.md) · [Trust setup](../../../docs/development/trust.md) · [Delegation](../delegation/README.md) · [Authentication tests](../../../tests/authentication/) · [Browser confirmation](../../../examples/browser-confirm/README.md) · [Copy into Booking](../../../examples/booking/README.md)

**Promise.** One credential per server: Keycloak browser session cookies or Bearer access tokens ([Booking](../../../examples/booking/booking.go) mounts both on separate servers).

## Frontend contract

Serve UI and API on one HTTPS origin; keep OAuth tokens server-side. Call `GET /auth/session` on load and post-login (`401` → sign-in; `200` → `{"accountId":"217485ff-fde7-47a5-b473-b9a91a1eb971","csrfToken":"<opaque>"}`). Keep `csrfToken` in memory; clear on logout/account change. Session checks may renew access tokens without extending local idle expiry.

| Request | Contract |
| --- | --- |
| `GET /auth/login` | Top-level nav, no query string; follow `302` to Keycloak. Newer tab login supersedes earlier attempts. |
| `GET /auth/callback` | Receives `iss`, `state`, `code`; consumes attempt once, sets session cookie, `303` to `/`. Never retry or pass return URL. |
| Protected ops | Send `X-CSRF-Token` on non-`GET`/`HEAD` (e.g., [POST /v1/confirm](../../../examples/browser-confirm/README.md#confirm-as-the-signed-in-employee) takes `{"value":5}`, returns account UUID/value). Keep `GET`/`HEAD` read-only. |
| `POST /auth/logout` | Empty same-origin request; `204` clears cookie and deletes local session (idempotent). Retry after lost reply or `503`. |
| `POST /auth/logout/sso` | Same-origin top-level form; local logout first, then `303` to Keycloak (interrupting leaves local session closed). |
| `GET /auth/signed-out` | Provider redirect; valid single-use browser-bound state → `303` to `/`; invalid return proves nothing and creates no session. |

* **Cookies & headers:** Host-only, `Secure`, `HttpOnly`, `Path=/`: `__Host-session` (`SameSite=Strict`), short-lived `__Host-authorization` (`SameSite=Lax`). Responses set `Cache-Control: no-store`, `Referrer-Policy: no-referrer`.
* **Isolation:** Writes and both logouts require exact `Origin` and (if present) `Sec-Fetch-Site: same-origin`; logouts work without CSRF even when signing keys fail verification. Disable credentialed CORS; duplicate session cookies or `Authorization` fail session auth.

### Handle failures

Errors use [application/problem+json](../web/json.go) (`status`, `code`, `title`); UI owns navigation.

| Response | Client action |
| --- | --- |
| `400 invalid_request` (return) | Discard attempt; start new flow. |
| `401 unauthorized` | Offer sign-in. Bearer API sends `WWW-Authenticate: Bearer`; send one `Authorization: Bearer <access-token>`, no session cookie. |
| `403 forbidden` | Show refusal; check origin, CSRF, eligibility, scope; no login loops. |
| `503 dependency_unavailable` | Keep state, retry safe reads (concurrent refresh on another replica can briefly trigger; failed code exchange needs new login). Readiness/overload returns `503 unavailable`. |

Uncertain writes follow operation recovery: `POST /v1/confirm` appends per submit (reconcile first); [POST /v1/invitations](../../../docs/contracts/invitations.md#recover-a-submission) keeps input, key, account, team (recheck account post-relogin).

## Assemble the server

Copy [bearer](bearer/) + [tlsroots](../tlsroots/) (add [browser](browser/) for sessions). Keep [OIDC test issuer](../../../tests/fixtures/oidc/) and [PostgreSQL auth tests](../../../tests/authentication/) in tests.

* **Trust:** Embed [`identity.TrustSource`](bearer/trust.go) (`Issuer`, `CAFile`) + [`identity.Profile`](bearer/profile.go) (`ClientID`, `Audience`); open one `*identity.Trust` per issuer per process via [`identity.OpenTrust`](bearer/trust.go) and defer `trust.Close()` (cancels refreshes, closes idle conns; see [Booking](../../../examples/booking/internal/app/server.go), [Invitations](../../../examples/invitations/internal/app/server.go)).
  * `TrustSource.Validate`: lowercase HTTPS `/realms/<realm>` (rejects leading-zero ports, wildcard/multicast/4-in-6 IPs) and rejects blank/`"system"` `CAFile` without disk access.
  * `OpenTrust`: loads PEM roots via [`tlsroots.LoadFile`](../tlsroots/roots.go); defaults `1s` timeout, `64 KiB` JWKS cap, `1m` refresh interval, `1h` max trusted key age. Use [`identity.NewTrust`](bearer/trust.go) for in-memory `*x509.CertPool`, custom clock, or custom limits.
  * Config errors (`Issuer`, `CAFile`, `Profile`, `Bearer` scope, `NewTrust` limits) wrap `identity.ErrConfig` without contacting provider or leaking paths. [`web.NewProtected`](../web/server.go) verifies trust pre-serve (cold JWKS outage, untrusted cert, or unusable keys abort startup with no probes; restart after recovery).
  * Derives `auth`, `token`, `certs`, `revoke`, `logout` under `<issuer>/protocol/openid-connect/` without discovery (verify against realm). Outbound HTTP: TLS 1.3, ignores `HTTP_PROXY`/`HTTPS_PROXY`, refuses redirects.

| Server | Wiring and readiness |
| --- | --- |
| [Bearer API](bearer/bearer.go) | `auth, err := identity.Bearer(trust, profile, scope)` (exact `ClientID`, one `Audience`, one scope). Pass `auth` to `web.NewProtected` ([Invitations](../../../examples/invitations/internal/app/server.go)) or `auth.Ready` + `server.Routes.Use(auth.Middleware)` on `web.NewNoStore`. Read `identity.Caller(ctx)`. No PostgreSQL/secret/session key. Pair with [`delegation`](../delegation/README.md) (`identity.NewExchanger`, `trust.DelegatedAccess`) for RFC 8693 RPCs. |
| [Browser app](browser/server.go) | `browser.New` (`browser.Config`, trust, PostgreSQL pool, account resolver); call `Register(server)` before generated ops. Read `browser.AccountID(ctx)`. Pass `browser.Ready(ctx, pool)` with product checks (skips issuer so local logout stays routable during outages). |

Both protect handlers pre-decode, exempt exact `GET` `/livez` and `/readyz`, reject missing callers, and map accounts by `(issuer, subject)` (Browser confirmation requires existing link; Booking registers only at login; [browser middleware](browser/routes.go) rechecks UUID per request). Ops still enforce tenant/action/resource permissions (incl. before replay). User tokens never authenticate service peers.

### Register the browser client

Base on [realm_test.go](../../../tests/authentication/keycloak/realm_test.go) and [Keycloak admin guide](https://www.keycloak.org/docs/latest/server_admin/index.html):

* **Origin/routes:** Public HTTPS `Origin` (no trailing slash), preserve `Host`. Register `/auth/callback`, `/auth/signed-out`, `/auth/backchannel-logout`; disable front-channel logout; require `sid` on back-channel logout.
* **Client:** Confidential (e.g. `invitations-web`), Standard Flow, PKCE S256, `client_secret_basic`, `ClientSecret` from secret file; disable implicit, direct grants, service accounts, excess scopes; refresh revocation max reuse `0`.
* **Mappers:** `access.token.header.type.rfc9068=true`, one `aud` (`invitations-api`), string `client_id` (`invitations-web`) in access tokens only; request `openid` + one product scope (`invitations.write`; test uses `read`); no offline access.
* **Budgets:** Positive `AttemptTTL`, `IdleTTL` ≤ `AbsoluteTTL` (match provider), `RefreshTimeout`, nonnegative `RefreshBefore` < access lifetime. In-handler synchronous renewal drains cleanly under `Shutdown.WaitTime`: budget `TimeoutMillis` and `Shutdown.WaitTime` for `3 * RefreshTimeout` (provider call + detached DB commit/abort), matching the `3 * RefreshTimeout` DB refresh lease. Sync clocks.

### Check issued tokens

Verify against [access](bearer/token.go), [OIDC](bearer/oidc.go), and [signing keys](bearer/keys.go). All profiles require protected header `alg=RS256`, nonempty `kid`, expected `typ`; exact `iss`, one `aud`, `iat`, `exp`, valid `nbf` (if set), matching `azp` (if set).

| Profile | Additional requirements |
| --- | --- |
| Access · `at+jwt` | Resource `aud`, `sub`, `jti`, `client_id`, required scope; on login match ID `iss`, `sub`, `sid`. |
| Delegated · `at+jwt` | Target `aud`, `sub`, `jti`, nonempty `sid`, `azp == client_id` matching mTLS peer's Keycloak client; scopes never widened past user token. |
| ID · `JWT` | Client `aud`, `sub`, `sid`, login `nonce`, `at_hash` if present; renewed ID matches identity, session, `nonce` if present. |
| Logout · `logout+jwt` | Client `aud`, `jti`, `sid`, back-channel logout event, no `nonce`, consistent `sub` if present. |

Back-channel logout: `POST /auth/backchannel-logout`, single `logout_token` in `application/x-www-form-urlencoded` body ≤ `64 KiB`, no query params or `Content-Encoding`. Signature authenticates; revokes `(issuer, client, sid)` (`200` incl. valid repeats, `400` invalid, `503` unavailable).

## Operate and recover

* **Storage & pruning:** Apply [attempts.sql](browser/attempts.sql) and [schema.sql](browser/schema.sql) as migration role; grant app `SELECT`/`INSERT`/`UPDATE`/`DELETE` + [product grants](../../../examples/browser-confirm/grants.sql). Match schema/key versions across replicas; restrict `identity_attempts` (PKCE verifiers). Schedule `browser.PruneAttempts(ctx, pool)` and `browser.PruneSessions(ctx, pool)`. Drain before closing trust/pool.
* **Rotation & outages:**
  * **JWKS:** Verification and `trust.Ready` share on-demand fetch (`RefreshInterval` = `1m` post-completion; failure-cooldown retries → `ErrRefreshLimited`). Fetch replaces all keys (unknown `kid` → `401`). [Pending refresh](bearer/trust.go) past `250 ms` `/readyz` returns `503` while finishing; failed fetch keeps valid cache serving `200` for known keys (`503` unknown `kid`), never extends `MaxAge`, and returns `503` once expired ([bearer_test.go](bearer/bearer_test.go)). Publish old+new `kid`, wait ≥ `1m`, verify all replicas, switch signer, wait expiry + skew, remove old key.
  * **CA bundles, server certs, OAuth secrets:** Startup-loaded; restart to rotate ([refresh guide](../../../docs/development/trust.md#key-certificate-and-secret-refresh)).
  * **Session keys:** Map version IDs in `Keys` to random 32-byte keys outside DB. Deploy new version to readers before `ActiveKey`; retain old versions until rows refresh/expire/prune (check `key_id` counts; unreadable → `503`).
* **Refresh failures:** One replica claims session version outside TX pre-Keycloak; replacement rotates refresh token, preserves identity, adds no scopes, saves against same version:

| Failure | Expected behavior |
| --- | --- |
| Not sent | Release claim for retry. |
| Dependency failed | Keep still-valid access token; else `503` (not `401`, avoids redirect loops). |
| `invalid_grant` or reply lost post-send | Require new login; never reuse uncertain refresh token. |
| Replica died pre-commit confirmation | Use committed replacement or wait claim expiry; never clear manually. |

* **Logout & restore:** Local logout deletes session before best-effort refresh revocation (other clients/silent sign-in may persist); SSO logout confirms at provider. Bearer JWTs live until expiry; missed back-channel logout persists until refresh denial/expiry. On restore with uncertain revocation history: stop traffic, drain writers, clear only `identity_attempts` and `identity_sessions` via schema owner (keep links/data/obligations/receipts), force login; on compromise also rotate secrets, drop trust, revoke grants. Roll back binary, client settings, trust roots, and uncompromised keys together; verify fresh login, same UUID, protected access, logout, revoked cookie → `401`, discarded callback → `400` across replicas.
* **Diagnostics:** Events `bearer authentication` (`outcome`) and `browser authentication` (`action`, `outcome`): distinguish `insufficient_scope`/`jwks_unavailable`, `csrf denied`/`session unavailable`, `refresh not_sent`/`refresh ambiguous`, `logout accepted` + `revocation unavailable`. Verify [redaction](../../../tests/authentication/telemetry_test.go) across app/ingress/exporter (no query strings, redirect params, credential headers, cookies, forms, bodies, secrets, or account/subject/session/token/operation IDs in labels). Rehearse outage/rotation/restore/rollback through target ingress.

### Implementation invariants

* **Account resolver:** `browser.ErrForbidden` (or `uuid.Nil, nil`) → `403 forbidden`; other non-nil errors → `503 dependency_unavailable`; canceled contexts return without emitting `unavailable`.
* **Advisory lock order:** Session creation, local logout, SSO logout acquire two-arg `prevLock` (`"prev\x00"`) before `identity_attempts`/`identity_sessions`; session creation acquires single-arg `sidLock` (`int64`) after `prevLock`; back-channel revocation acquires only `sidLock`. Strict order: `prevLock` → `sidLock` → `identity_attempts` → `identity_sessions`.
* **Strict JWT JSON:** Header and payload pass `encoding/json/jsontext` duplicate-key check before `jwt/v5` decodes claims.
* **Refresh ambiguity & cleanup:** `httptrace.ClientTrace.GotConn` distinguishes pre-send (`errNotSent`, release lease) from post-send uncertainty (leave revoked or expire lease). Post-exchange DB commit/abort uses `context.WithoutCancel` with bounded `RefreshTimeout` so disconnect cannot strand a rotated refresh token.
* **Basic auth:** Outbound token/revocation calls form-URL-escape `client_id` and `client_secret` per RFC 6749 §2.3.1.
* **Session AEAD AD:** AES-256-GCM binds ciphertext to `encoding/json/v2` metadata with explicit tags (`browser/vault.go`) — persisted wire format; changing tags/keys invalidates sessions.
