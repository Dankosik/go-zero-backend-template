# Invitations

[Browser authentication](../../../../internal/platform/identity/README.md) · [HTTP contract](invitations.api) · [Assembly](invitations.go)

An administrator links an invited employee's account UUID to the exact Keycloak issuer and subject before login. The runtime can read this link and record confirmations. It cannot register an employee. Email and client-supplied account IDs play no part in the lookup.

## Assemble the application

Use the `invitations-web` browser client, the `invitations-api` audience and the product's required scope. Serve the UI and API on the same HTTPS origin. Pass the configured trust source and application pool to `invitations.New`. It returns a go-zero server with the session middleware, authentication endpoints, generated operation and probes. The caller owns both dependencies even if construction fails. Drain the server before closing them. Readiness checks writable database connectivity, required tables and runtime privileges without calling the issuer so local logout remains available during a provider outage.

Apply the SQL once in an empty private schema as the migration owner. When adopting the repository's [operator setup](../../../../deploy/postgres.sql) and Goose runner (`dev/migrate`), wrap [attempts.sql](../../../../internal/platform/identity/browser/attempts.sql), [schema.sql](../../../../internal/platform/identity/browser/schema.sql), [invitations schema.sql](schema.sql) and [grants.sql](grants.sql) inside a versioned `-- +goose Up` migration with `app.`-qualified object names and the concrete `invitations_app` role. Do not initialize an `app` schema via standalone `psql -f` if you later plan to manage that same schema with `dev/migrate`, because standalone `psql` leaves Goose history uninitialized.

For a standalone non-Goose database with a dedicated schema and `invitations_app` role, point both logins at that schema and run from the repository root with the migration connection selected:

```sh
auth=internal/platform/identity/browser
service=tests/adoption/testdata/invitations
PGOPTIONS='-c search_path=app' psql -X -v ON_ERROR_STOP=1 -v app_role=invitations_app -1 \
    -f "$auth/attempts.sql" -f "$auth/schema.sql" -f "$service/schema.sql" -f "$service/grants.sql"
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

Run `just tools --api` once if goctl is missing. The [script](generate.sh) stages goctl in a temporary module and copies back only `internal/handler/routes.go` and `internal/types/types.go`. Review the contract and both outputs together.

```sh
service=tests/adoption/testdata/invitations
bash "$service/generate.sh"
git diff --exit-code -- "$service"
go test -race -count=1 -v "./$service"
go test -tags=auth -race -count=1 -v "./$service" ./tests/authentication
```

Plain `go test` runs the database-free fail-closed handler checks without skipping. Set `P15_DATABASE_URL` to an administrator connection on a disposable PostgreSQL instance before running `-tags=auth`; tagged PostgreSQL tests fail immediately when `P15_DATABASE_URL` is absent. The fixture creates isolated schemas and rolls back a temporary role. The [browser flow tests](../../../authentication) exercise the assembled server.
