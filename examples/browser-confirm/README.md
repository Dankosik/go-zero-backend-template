# Confirm a value after browser sign-in

[Browser authentication](../../internal/platform/identity/README.md) · [HTTP contract](browser-confirm.api) · [Assembly](server.go)

`POST /v1/confirm` appends one confirmation per submission with no replay key (for idempotent writes see [Invitations](../invitations/)).

An administrator pre-links `employees(account_id, issuer, subject)` to the exact Keycloak issuer and subject via a separate trusted process before login. The runtime reads this link and inserts confirmations, never registers employees; email and client-supplied account IDs play no part in lookup.

## Assemble the application

* **Copy & config:** copy `server.go`, `browser-confirm.api`, `internal/`, the DB-free test, and SQL ([shared rules](../README.md#shared-rules-for-all-examples)). Serve UI and API on one HTTPS origin; replace test issuer client `invitations-web` and audience `invitations-api` with product client, audience, and scope.
* **`browserconfirm.New`:** accepts trust source and app pool; returns a go-zero server with session middleware, auth endpoints, generated route, and probes. Caller owns both deps even on construction failure; drain before closing. Readiness checks writable DB, tables, and grants without calling the issuer so local logout survives provider outages.
* **Schema & Goose:** apply SQL once in an empty private schema as migration owner. For [Goose](../../internal/platform/postgres/migrate/), give [`00001_browser_confirm.sql`](migrations/00001_browser_confirm.sql), [`attempts.sql`](../../internal/platform/identity/browser/attempts.sql), and [`schema.sql`](../../internal/platform/identity/browser/schema.sql) unique versions, schema-qualify objects, and replace the `psql` var in [`grants.sql`](grants.sql) with the concrete role (direct `psql` leaves Goose uninitialized). Maintain tables in product migrations; session resets must preserve `employees` and `confirmations`.

For `psql` (empty `app` schema, `confirm_app` role with schema access), from repo root:

```sh
auth=internal/platform/identity/browser
service=examples/browser-confirm
PGOPTIONS='-c search_path=app' psql -X -v ON_ERROR_STOP=1 -v app_role=confirm_app -1 \
    -f "$auth/attempts.sql" -f "$auth/schema.sql" \
    -f "$service/migrations/00001_browser_confirm.sql" -f "$service/grants.sql"
```

## Confirm as the signed-in employee

Sign in and fetch `csrfToken` per the [frontend contract](../../internal/platform/identity/README.md#frontend-contract), then send same-origin `POST /v1/confirm` (`Origin`, `__Host-session`, `X-CSRF-Token`, `Content-Type: application/json`) with required signed 32-bit integer `{"value":5}` -> `200` `{"accountId":"217485ff-fde7-47a5-b473-b9a91a1eb971","value":5}` (appending one `confirmations` row).

* **Errors:** `401` missing/invalid session; `403` unlinked account, invalid `Origin`, or invalid `X-CSRF-Token`; `400` malformed JSON with valid credentials; `503`/lost reply -> check `confirmations` before resubmitting (no replay key).

## Regenerate and verify

```sh
just generate http
git diff --exit-code -- examples/browser-confirm/internal/handler/routes.go examples/browser-confirm/internal/types/types.go
go test -race -count=1 ./examples/browser-confirm
go test -tags=integration -race -count=1 ./examples/browser-confirm/integration ./tests/authentication
```

| Suite | File | Coverage |
| --- | --- | --- |
| Confirm integration | [confirm_test.go](integration/confirm_test.go) | App grants, exact `(issuer, subject)` match, readiness, cancellation, linked-employee deletion. |
| Browser flows | [tests/authentication](../../tests/authentication/) | Assembled server flows. |
| Keycloak + Chrome | [keycloak/README.md](../../tests/authentication/keycloak/README.md) | Real login across two instances. |
