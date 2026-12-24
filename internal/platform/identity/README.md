# Application sign-in and API authentication

[Catalog](../README.md) · [Trust setup](../../../docs/development/trust.md) · [Delegation](../delegation/README.md) · [Authentication tests](../../../tests/authentication/) · [Browser confirmation](../../../examples/browser-confirm/README.md) · [Copy into Booking](../../../examples/booking/README.md)

Choose one credential per server. A browser signs in through Keycloak and sends a session cookie to its own application. An independent API takes a Bearer access token for that resource. [Booking](../../../examples/booking/booking.go) mounts the same operation on separate servers to demonstrate both.

## Frontend contract

Serve the UI and API on one HTTPS origin. Let the browser handle cookies. Keep OAuth tokens on the server. On page load and after sign-in, call `GET /auth/session`. Offer sign-in on `401`. A `200` returns the account UUID and CSRF token.

```json
{"accountId":"217485ff-fde7-47a5-b473-b9a91a1eb971","csrfToken":"<opaque>"}
```

Keep the CSRF token in memory for this session. Discard it on logout or account change. Checking the session can renew access tokens but never extends the local idle deadline.

| Request | What to do and expect |
| --- | --- |
| `GET /auth/login` | Navigate the top-level page without a query string. Follow the `302` to Keycloak. If another tab starts a login, complete the latest attempt. |
| `GET /auth/callback` | Keycloak returns the browser with `iss`, `state` and `code`. The server consumes the bound attempt once, sets a fresh session cookie and returns `303` to `/`. Never retry the callback or supply a return URL. |
| Protected operations | Send `X-CSRF-Token` with the current value on methods other than GET and HEAD. For example, [POST /v1/confirm](../../../examples/browser-confirm/README.md#confirm-as-the-signed-in-employee) takes JSON `{"value":5}` and returns the account UUID and value. Keep GET and HEAD read-only. |
| `POST /auth/logout` | Send an empty same-origin request. A `204` clears the cookie and confirms that the local session is gone, including on repeat. Retry this logout after a lost reply or `503`. |
| `POST /auth/logout/sso` | Submit a same-origin form as a top-level navigation. Local logout happens first. Follow the `303` to confirm sign-out at Keycloak. Interrupting confirmation leaves the local session closed. |
| `GET /auth/signed-out` | The provider redirects here. A valid single-use state bound to this browser returns `303` to `/`. An invalid return proves nothing about SSO and creates no session. |

Both cookies are host-only, `Secure`, `HttpOnly` and scoped to `Path=/`. The `__Host-session` cookie uses `SameSite=Strict`. The short-lived `__Host-authorization` binding uses `SameSite=Lax` for top-level returns. Browser authentication responses set `Cache-Control: no-store` and `Referrer-Policy: no-referrer`.

Business writes and both logout requests require one exact `Origin` and, when present, one `Sec-Fetch-Site: same-origin`. The two logout requests work without a CSRF header, even when the session endpoint cannot verify signing keys. Keep credentialed cross-origin access disabled. Duplicate session cookies or an `Authorization` header fail session authentication.

### Handle failures

Authentication failures use [application/problem+json](../web/json.go) with `status`, `code` and `title`. The API leaves navigation to the UI.

| Response | Client action |
| --- | --- |
| `400 invalid_request` on a return | Discard the failed attempt. Start a new flow. |
| `401 unauthorized` | Offer sign-in. A separate Bearer API sends `WWW-Authenticate: Bearer`. Its caller must send one `Authorization: Bearer <access-token>` and omit the session cookie. |
| `403 forbidden` | Show the refusal. Check origin, CSRF, account eligibility and scope. Avoid automatic login loops. |
| `503 dependency_unavailable` | Keep local state and retry a safe read later. Concurrent refresh can briefly cause this on a second replica. If the code exchange failed, start a new login after recovery. Server readiness and overload admission separately return `503 unavailable`. |

After an uncertain write, check the operation's recovery contract. The [browser confirmation](../../../examples/browser-confirm/README.md) at `POST /v1/confirm` appends a row on every submission. Reconcile before resubmitting. For [protected creation](../../../docs/contracts/invitations.md#recover-a-submission) at `POST /v1/invitations`, retain the original input, key, account and team. Recheck the account after a new login.

## Assemble the server

Copy [bearer](bearer/) and [tlsroots](../tlsroots/) for the `identity` package and its tests. Include [browser](browser/) only for browser sessions. The [OIDC test issuer](../../../tests/fixtures/oidc/) and [PostgreSQL authentication tests](../../../tests/authentication/) stay in the test suite.

For operator-configured services, embed [`identity.TrustSource`](bearer/trust.go) (`Issuer`, `CAFile`) alongside the application's [`identity.Profile`](bearer/profile.go) (`ClientID`, `Audience`) and open one `*identity.Trust` per issuer per process via [`identity.OpenTrust`](bearer/trust.go). `TrustSource.Validate` checks canonical lowercase HTTPS `/realms/<realm>` issuer syntax (rejecting leading-zero ports and wildcard, multicast or 4-in-6 IP literals) and rejects blank or `"system"` CA paths without touching the filesystem; `OpenTrust` loads explicit PEM roots through [`tlsroots.LoadFile`](../tlsroots/roots.go) and applies bounded defaults (`1s` timeout, `64 KiB` JWKS cap, `1m` refresh interval, `1h` max trusted key age). Use [`identity.NewTrust`](bearer/trust.go) directly when supplying an in-memory `*x509.CertPool`, custom clock or custom limits.

Configuration errors (`Issuer`, `CAFile`, `Profile`, `Bearer` scope or `NewTrust` limits) wrap `identity.ErrConfig` without contacting the provider or leaking file paths. [`web.NewProtected`](../web/server.go) checks trust before serving. A cold JWKS outage, an untrusted issuer certificate or unusable keys prevent startup. No probes are available on that instance. After recovery, start the API again.

The process owner defers `trust.Close()` to cancel in-flight refreshes and close idle issuer connections on partial startup and shutdown. [Booking](../../../examples/booking/internal/app/server.go) and [Invitations](../../../examples/invitations/internal/app/server.go) own the profile, resource checks and cleanup order.

The package derives the `auth`, `token`, `certs`, `revoke` and `logout` endpoints under the issuer's `/protocol/openid-connect/` without runtime discovery. Verify those paths against the deployed realm. The outbound HTTP client requires TLS 1.3, ignores ambient `HTTP_PROXY`/`HTTPS_PROXY` variables and refuses redirects.

| Server | Wiring and readiness |
| --- | --- |
| [Bearer API](bearer/bearer.go) | Build `auth, err := identity.Bearer(trust, profile, scope)` with the exact `ClientID`, one resource `Audience` and one required scope. For [protected HTTPS](../../../examples/invitations/internal/app/server.go) pass `auth` directly to `web.NewProtected` alongside the service's own readiness check. For a loopback example on `web.NewNoStore`, pass `auth.Ready` to readiness and call `server.Routes.Use(auth.Middleware)` before registering operations. Read `identity.Caller(ctx)`. Authentication alone needs no PostgreSQL, client secret or session key. Pair with [`delegation`](../delegation/README.md) when calling another unary RPC service on behalf of that user via RFC 8693 token exchange (`identity.NewExchanger` and `trust.DelegatedAccess`). |
| [Browser application](browser/server.go) | Pass `browser.Config`, trust, a shared PostgreSQL pool and a product account resolver to `browser.New`. Call `Register(server)` before mounting generated operations. Read `browser.AccountID(ctx)`. Call `browser.Ready(ctx, pool)` alongside product table checks in readiness without calling the issuer so local logout stays routable during issuer outages. |

Both profiles protect business handlers before body decoding and exempt exact GET probes `/livez` and `/readyz`. Reject a missing caller. Resolve accounts by exact issuer and subject. Browser confirmation requires an existing employee link. Booking permits registration only during login. The [browser middleware](browser/routes.go) checks the current mapping against the stored UUID on subsequent requests. The operation must still check current tenant, action and resource permissions, including before replay. A user token alone cannot authenticate a service peer.

### Register the browser client

Start with the [disposable realm settings](../../../tests/authentication/keycloak/realm_test.go) and the [Keycloak administration guide](https://www.keycloak.org/docs/latest/server_admin/index.html). Use the product's actual origin, credentials and lifetimes.

* Set `Origin` to the public HTTPS origin without a trailing slash. Preserve the public Host through ingress. Register the exact origin plus `/auth/callback`, `/auth/signed-out` and `/auth/backchannel-logout` for login, post-logout and back-channel logout respectively. Disable front-channel logout and require the session ID on back-channel logout.
* Use a confidential client such as `invitations-web` with Standard Flow, PKCE S256 and `client_secret_basic`. Load `ClientSecret` from a protected secret file. Disable implicit flow, direct grants, service accounts and excess scopes. Enable refresh token revocation with maximum reuse zero.
* Set `access.token.header.type.rfc9068=true`. Map one audience (`invitations-api`) and a string `client_id` (`invitations-web`) into access tokens only. The browser requests `openid` and one configured product scope, such as `invitations.write`. Match the scope in Keycloak and the server. The disposable Keycloak test uses `read`. Exclude offline access.
* Set positive `AttemptTTL`, `IdleTTL`, `AbsoluteTTL` and `RefreshTimeout`. Keep idle at or below absolute expiry and align both with provider session lifetimes. Choose a nonnegative `RefreshBefore` shorter than the access lifetime. Synchronous renewal runs inside the request handler rather than a detached goroutine so `Shutdown.WaitTime` drains cleanly before closing the pool and trust source; budget `TimeoutMillis` and `Shutdown.WaitTime` for up to `3 * RefreshTimeout` (provider call plus bounded detached database commit and abort/recovery cleanup), matching the `3 * RefreshTimeout` database refresh lease. Synchronize provider, application and database clocks.

### Check issued tokens

Verify actual login and refresh responses against the [access token profile](bearer/token.go) and [OIDC token profiles](bearer/oidc.go). The protected header must contain exactly `alg=RS256`, a nonempty `kid` and the expected `typ`. Use the configured issuer's [signing keys](bearer/keys.go). Check the exact issuer, one audience, `iat` and `exp`. When present, `nbf` must allow use now and `azp` must match the client.

| Profile | Additional requirements |
| --- | --- |
| Access · `at+jwt` | Resource audience, subject, `jti`, client ID and required scope. Match the ID token's issuer, subject and any supplied session ID on login. |
| Delegated · `at+jwt` | Target service audience, subject, `jti`, nonempty `sid`, exact `azp == client_id` matching the authenticated mTLS peer's bound Keycloak client, and scopes never widened beyond the incoming user token. |
| ID · `JWT` | Client audience, subject, `sid`, original nonce on login and `at_hash` when supplied. Validate any renewed ID token against the same identity and session, including the nonce if present. |
| Logout · `logout+jwt` | Client audience, `jti`, `sid`, back-channel logout event, no nonce and consistent subject if supplied. |

Keycloak sends `POST /auth/backchannel-logout` with a single `logout_token` in an `application/x-www-form-urlencoded` body up to 64 KiB. Omit query parameters and `Content-Encoding`. The signature authenticates the request. A valid notification revokes matching sessions by issuer, client and `sid`. Expect `200` including valid repeats, `400` for invalid input and `503` if trust or storage is unavailable.

## Operate and recover

Apply [attempts](browser/attempts.sql) and [sessions](browser/schema.sql) in the product's private schema with the migration role. Give the app role SELECT, INSERT, UPDATE and DELETE on those tables plus its [product-specific grants](../../../examples/browser-confirm/grants.sql). Keep the same schema and key versions across replicas. The database holds cookie hashes and encrypted access and refresh tokens. Restrict access to attempts, which hold short-lived PKCE verifiers. Schedule `browser.PruneAttempts(ctx, pool)` and `browser.PruneSessions(ctx, pool)` to remove expired state. Drain requests before closing trust and the pool.

### Rotate keys

**Signing keys.** Verification and `trust.Ready` share an on-demand JWKS fetch. The next attempt is eligible `RefreshInterval` after the previous one finishes. A successful fetch replaces all keys. An unknown `kid` then gives `401` until another fetch confirms it.

A [pending refresh](bearer/trust.go) can outlast the 250 ms `/readyz` deadline even with cached keys. The probe returns `503` and the fetch continues under its own timeout. After a failed fetch, a later probe can return `200` while cached keys are still valid. Known signatures can then verify, but an unknown key gives `503`. Failed refreshes never extend `MaxAge`. Once the cached keys expire, readiness and verification requiring those keys return `503` until a successful fetch. [Mounted HTTP tests](bearer/bearer_test.go) cover the slow probe, expiration and recovery. A retry during the failure cooldown can report `ErrRefreshLimited`.

Publish old and new public keys with distinct IDs. Wait at least `RefreshInterval` (`1m`) and check propagation on every replica before switching signers. Allow outstanding tokens to expire, including a margin for clock differences. After removal, verify rejection of old signatures and acceptance of new ones on every replica.

**Mounted CA bundles, server certificates and client secrets.** Unlike JWKS signing keys, `Identity.CAFile`, HTTPS server certificates and OAuth client secrets are loaded once at process startup and require a process restart to rotate (see [Trust setup](../../../docs/development/trust.md#key-certificate-and-secret-refresh)).

**Session keys.** Supply `Keys` as version IDs mapped to independent random 32-byte keys outside the database. Distribute the new version to every reader before selecting it as `ActiveKey`. New sessions and successful refreshes use the active key. Keep old versions until their rows refresh or expire and are pruned. Check counts grouped by `key_id`. An unreadable version gives `503` on session lookup.

### Recover from provider failures

**Refresh.** One replica claims the session version before contacting Keycloak outside a transaction. A replacement must rotate the refresh token, preserve identity and add no scopes. The server saves it only against the same active version.

| What happened | What to expect |
| --- | --- |
| The request could not be sent | The server can release the claim for another attempt. |
| A dependency failed during renewal | The session can retain only the still-valid access token. Without usable access, expect `503` during the failure rather than `401` so clients do not enter redirect loops against an unavailable provider. |
| Keycloak returned `invalid_grant` or the response was lost after sending | Expect a new login. Never reuse a refresh token with an uncertain outcome. |
| A replica stopped before confirming storage | Use the committed replacement or let the abandoned claim expire. Never clear a pending claim by hand. |

**Logout.** Local logout deletes the session before a bounded, best-effort refresh revocation. Other clients and silent sign-in can remain active. SSO logout uses the provider confirmation flow. Previously issued Bearer JWTs can still work until expiry. A missed notification can leave browser access until refresh denial or session expiry. Keep current account and permission checks in place.

### Restore data or roll back a release

1. Stop traffic and drain writers. For a compromise, replace exposed secrets, remove affected trust on every replica, invalidate affected sessions and revoke grants at the provider.
2. After restoring a backup with uncertain revocation history, use the schema owner to clear only `identity_attempts` and `identity_sessions` in the restored product schema. Preserve account links, business data, outstanding obligations and replay records. Require fresh login.
3. For a release rollback, restore a compatible protected binary, client settings, trust roots and uncompromised key versions together. Keep routes closed if compatibility is uncertain.
4. Before reopening, verify new login, the same authorized UUID, protected access and logout across replicas. A revoked cookie must return `401` and a discarded callback must return `400`.

### Diagnostics

Inspect structured logs and span events named `bearer authentication` (outcome) and `browser authentication` (action and outcome). Distinguish `insufficient_scope` from `jwks_unavailable`, `csrf denied` from `session unavailable`, and `refresh not_sent` from `refresh ambiguous`. A `logout accepted` followed by `revocation unavailable` means external revocation remains unconfirmed.

Check [redaction](../../../tests/authentication/telemetry_test.go) at the application, ingress and exporter before enabling delivery. Exclude query strings, redirects with parameters, headers carrying credentials, cookies, forms, bodies and secrets. Keep account IDs, subjects, session IDs, token IDs and operation keys out of labels. Rehearse outage, rotation, restore and rollback through the target ingress separately from local checks.

### Implementation invariants

* **Account resolver errors.** Return `browser.ErrForbidden` (or `uuid.Nil, nil`) when an identity is unlinked or ineligible (`403 forbidden`). Any other non-nil error maps to `503 dependency_unavailable`, while canceled request contexts return without emitting an `unavailable` outcome.
* **Advisory lock namespaces and order.** Session creation, local logout and SSO logout acquire the two-argument `prevLock` (`"prev\x00"` namespace) before touching `identity_attempts` and `identity_sessions`; session creation acquires the single-argument `sidLock` (`int64`) after `prevLock`, while back-channel revocation acquires only `sidLock`. Keep this strict order (`prevLock` → `sidLock` → `identity_attempts` → `identity_sessions`) so concurrent relogin, logout and back-channel logout serialize without deadlocking.
* **Strict JWT JSON parsing.** Both JWT header and payload JSON pass through `encoding/json/jsontext` duplicate-key validation before `jwt/v5` decodes claims, rejecting duplicate-key smuggling.
* **Refresh transport ambiguity and cleanup.** `httptrace.ClientTrace.GotConn` distinguishes pre-send failures (`errNotSent`, safe to release the refresh lease) from post-send uncertainty (leave the session revoked or let the lease expire). Post-exchange database commit and abort run under `context.WithoutCancel` with a bounded `RefreshTimeout` budget so a client disconnect cannot strand a rotated refresh token.
* **Client Basic authentication.** Outbound token and revocation calls form-URL-escape `client_id` and `client_secret` per RFC 6749 section 2.3.1 before building the HTTP Basic header.
* **Session AEAD associated data.** AES-256-GCM binds stored ciphertext to session metadata serialized via `encoding/json/v2` with explicit field tags (`browser/vault.go`). Treat those tag names and key set as a persisted wire format; changing them invalidates existing encrypted sessions.
