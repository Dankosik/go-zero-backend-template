# Confirm a value after browser sign-in

[Browser authentication](../../internal/platform/identity/README.md) · [HTTP contract](browser-confirm.api) · [Assembly](server.go)

`POST /v1/confirm` appends one confirmation per successful submission. For a protected write that supports idempotent retries, see [Invitations](../invitations/).

An administrator links an invited employee's account UUID to the exact Keycloak issuer and subject before login. The runtime can read this link and record confirmations. It cannot register an employee. Email and client-supplied account IDs play no part in the lookup.

## Assemble the application

Copy `server.go`, the contract, `internal/`, the database-free test and the SQL. Keep `integration/` in this repository. Supply a command, pool, issuer trust, client registration and server settings. Serve the UI and API on the same HTTPS origin. The test issuer uses the `invitations-web` client and `invitations-api` audience. Configure the product's own client, audience and required scope.

Pass the configured trust source and application pool to `browserconfirm.New`. It returns a go-zero server with session middleware, authentication endpoints, the generated route and probes. The caller owns both dependencies even if construction fails. Drain the server before closing them. Readiness checks writable database connectivity, required tables and runtime privileges without calling the issuer so local logout remains available during a provider outage.

Apply the SQL once in an empty private schema as the migration owner. For [Goose](../../internal/platform/postgres/migrate/) give the [confirmation tables](migrations/00001_browser_confirm.sql), [attempts](../../internal/platform/identity/browser/attempts.sql) and [sessions](../../internal/platform/identity/browser/schema.sql) unique versions in the product's migration history. Qualify objects with the target schema and replace the psql variable in [grants.sql](grants.sql) with the concrete application role. Applying SQL directly leaves Goose history uninitialized.

For a database managed with psql, point both logins at a dedicated schema. With the migration connection selected, an empty `app` schema and a `confirm_app` role with schema access, run from the repository root.

```sh
auth=internal/platform/identity/browser
service=examples/browser-confirm
PGOPTIONS='-c search_path=app' psql -X -v ON_ERROR_STOP=1 -v app_role=confirm_app -1 \
    -f "$auth/attempts.sql" -f "$auth/schema.sql" \
    -f "$service/migrations/00001_browser_confirm.sql" -f "$service/grants.sql"
```

Provision `employees(account_id, issuer, subject)` through a separate trusted process. Maintain these tables in product migration history after adoption. A session reset must preserve `employees` and `confirmations`.

## Confirm as the signed-in employee

Navigate to `/auth/login`. After returning, fetch `GET /auth/session` with the session cookie. Send its current `csrfToken` in the same-origin request. The browser supplies the origin and cookie.

```http
POST /v1/confirm HTTP/1.1
Host: app.example.com
Origin: https://app.example.com
Cookie: __Host-session=<session>
X-CSRF-Token: <csrfToken>
Content-Type: application/json
Content-Length: 11

{"value":5}
```

The only input is a required signed 32-bit integer. A successful request appends one row to `confirmations` and returns HTTP 200 with the account from the verified session.

```json
{"accountId":"217485ff-fde7-47a5-b473-b9a91a1eb971","value":5}
```

Expect 401 without a session and 403 for an unlinked account, invalid origin or invalid CSRF token. A malformed JSON request with valid credentials gets 400. Each submission is a separate write. After a lost reply or a 503, check the stored result before resubmitting. This example has no replay key.

## Regenerate and verify

From the repository root, regenerate the route and types and run the database-free handler test. The integration checks need a local Docker socket for disposable PostgreSQL.

```sh
just generate http
git diff --exit-code -- examples/browser-confirm/internal/handler/routes.go examples/browser-confirm/internal/types/types.go
go test -race -count=1 ./examples/browser-confirm
go test -tags=integration -race -count=1 ./examples/browser-confirm/integration ./tests/authentication
```

[Integration checks](integration/confirm_test.go) cover application grants, account matching, readiness, cancellation and deletion of a linked employee. [Browser flows](../../tests/authentication/) exercise the assembled server. [Keycloak and Chrome](../../tests/authentication/keycloak/README.md) verify a real login across two instances.
