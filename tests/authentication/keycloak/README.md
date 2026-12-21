# Real Keycloak and Chrome

[Browser confirmation](../../../examples/browser-confirm/README.md) · [Booking RPC](../../../examples/booking/rpc/README.md) · [Identity](../../../internal/platform/identity/README.md) · [Delegation](../../../internal/platform/delegation/README.md) · [Client and realm settings](realm_test.go)

Run the opt-in test from the repository root with `P15_DATABASE_URL` set in the environment to a disposable PostgreSQL database that permits schema creation. The test creates a random schema and applies the browser session and confirmation SQL there. It fails if the connection setting is missing.

```sh
go test -tags=keycloak -race -count=1 -timeout=5m -v ./tests/authentication/keycloak
```

Install Chrome, OpenSSL with `req -addext`, Python and `uv`. The driver uses Playwright 1.56.0 with the installed Chrome channel. Use a local Docker socket with `host.docker.internal` able to reach host loopback, as on OrbStack for macOS. The first run downloads Playwright and the pinned Keycloak 26.8.3 image. An isolated development realm, temporary certificate, synthetic credentials, independent browser contexts and two browser-confirm instances are created for each run. Keep HTTP debug logging off.

The test terminates HTTPS on loopback. Chrome pins the temporary public key for the two sites. Keycloak uses its temporary trust store for the HTTPS callback to the application. Only the proxy-to-Keycloak hop uses HTTP on a dynamically assigned loopback port. The proxy can pause a successful token response or fail JWKS requests. The browser never supplies tokens to the application. The test reads them inside the proxy for independent refresh, Bearer and rotation checks.

## What to check

- Chrome returns from the Keycloak form with a Lax binding, then uses a Strict session cookie. Both instances accept the same employee. Rebuilding the first instance with a fresh pool and trust source preserves access. A write without CSRF fails, a valid one commits, and the final row count catches unwanted writes.
- After local logout both instances reject the old cookie. Keycloak denies that refresh grant. With another client active, its refresh and a silent authorization still work. Interrupting SSO confirmation keeps local access closed. Confirming it ends both refresh grants and silent sign-in. Previously issued access tokens are checked before and after wall-clock expiry.
- An administrator ends one Keycloak session while a successful refresh response is in flight. Its cookie fails on both instances before and after release. A repeated notification leaves a second device and a later login usable.
- Keycloak publishes a new RS256 key alongside the old one. The test exercises a JWKS outage and recovery, then deletes the old component while its tokens remain unexpired. Both instances must reject the old access, ID and logout tokens.
- [`TestKeycloakDelegation`](delegation_test.go) provisions a disposable `p16` realm with Standard Token Exchange V2 (`standard.token.exchange.enabled=true`, `fullScopeAllowed=false`, `serviceAccountsEnabled=false`, `access.token.header.type.rfc9068=true`, `included.client.audience` with `include.in.token.scope=false`) and runs two real OS processes (`booking-portal` -> Keycloak V2 -> mTLS -> `booking-rpc` -> PostgreSQL). It verifies allowed delegated creation and `GET` on the returned `Location` (with full and read-only tokens), `409 conflict`, local scope-narrowing protection against Keycloak V2 scope assignment, `ServiceOnly` health vs `RequiresUser` enforcement, wrong target audience and mismatched mTLS peer refusal, rejection of service-account (`client_credentials`, no `sid`) tokens, DB room revocation (`404` on read and `403` hiding `422` mismatch on replay before recovery), and immediate `401` refusal on both POST and GET after Keycloak user logout (`POST /users/{id}/logout`) or user disable (`enabled=false`).

Browser confirmation instances run in one Go test process, while `TestKeycloakDelegation` runs separate portal and RPC child processes over loopback TLS/mTLS. The short lifetimes and early signing-key deletion exercise failure cases. A deployment needs its own TLS, ingress, issuer configuration, database grants, rotation window and telemetry checks.
