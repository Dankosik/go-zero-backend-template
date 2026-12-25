# Real Keycloak and Chrome

[Browser confirm](../../../examples/browser-confirm/README.md) · [Booking RPC](../../../examples/booking/rpc/README.md) · [Identity](../../../internal/platform/identity/README.md) · [Delegation](../../../internal/platform/delegation/README.md) · [Realm settings](realm_test.go)

Set `P15_DATABASE_URL` to a disposable PostgreSQL DB allowing schema creation (creates a random schema and applies session/confirmation SQL; fails if unset), then run from repo root:

```sh
go test -tags=keycloak -race -count=1 -timeout=5m -v ./tests/authentication/keycloak
```

* **Prerequisites:** Chrome, OpenSSL (`req -addext`), Python + `uv`, Playwright `1.56.0` (Chrome channel), Docker with `host.docker.internal` reaching loopback (e.g. OrbStack). First run pulls Playwright and pinned Keycloak `26.8.3`. Keep HTTP debug logging off.
* **Topology:** Creates isolated realm, temp cert, synthetic creds and browser contexts per run. Loopback HTTPS terminates in-test (Chrome pins temp public key for both sites; Keycloak trusts temp CA for HTTPS callbacks); only proxy->Keycloak uses HTTP on a dynamic loopback port. The proxy pauses token replies or fails JWKS and reads tokens internally for independent refresh/Bearer/rotation checks (browser never supplies tokens to the app).

| Test | Decisive checks |
| --- | --- |
| [`TestKeycloak`](journey_test.go) | Two in-process `browser-confirm` instances over PG: `Lax` return -> `Strict` cookie on both; instance-1 rebuild (fresh pool + trust) preserves access; missing-CSRF fails, valid commits (row count checked). Local logout closes both instances and refresh grant while another client's refresh/silent auth continues; interrupted SSO keeps local access closed, confirming ends both refresh grants and silent sign-in; access tokens checked pre/post expiry. Admin logout during in-flight refresh closes cookies on both instances pre/post release (repeated notice spares 2nd device + later login). RS256 rotation tests JWKS outage/recovery and deletes old key while unexpired (rejects old access, ID, logout tokens). |
| [`TestKeycloakDelegation`](delegation_test.go) | Disposable `p16` realm with Standard Token Exchange V2 ([settings](../../../internal/platform/delegation/README.md#keycloak-2683), [`realm_test.go`](realm_test.go)) + 2 OS procs (`booking-portal` -> Keycloak V2 -> mTLS -> `booking-rpc` -> PG): delegated create + `GET` `Location` (full/read-only), `409 conflict`, local scope-narrowing vs Keycloak V2 scopes, `ServiceOnly` health vs `RequiresUser`, wrong aud/mTLS peer refusal, `client_credentials` (no `sid`) refusal, DB room revocation (`404` read; `403` hiding `422` pre-recovery), immediate `401` on `POST`/`GET` after `POST /users/{id}/logout` or `enabled=false`. |

**Boundaries:** `browser-confirm` runs in-process; `TestKeycloakDelegation` runs child processes over loopback TLS/mTLS. Short lifetimes and early key deletion test failures only; deployments own TLS, ingress, issuer config, DB grants, rotation window and telemetry ([test boundaries](../../README.md#test-ownership)).
