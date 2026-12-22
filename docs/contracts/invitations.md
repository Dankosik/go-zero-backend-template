# Invitations HTTP contract

[goctl input](../../examples/invitations/invitations.api) · [Handlers](../../examples/invitations/internal/handler/invitations.go) · [Mounted operation test](../../examples/invitations/internal/handler/operation_test.go) · [Adopt the example](../development/README.md)

An administrator invites a colleague and reads the invitation by ID. The [Bearer example](../../examples/invitations/internal/svc/bearer.go) serves one configured team. The server maps the token's verified issuer and subject to an existing account and checks current team membership. Send one access token for this API and omit the browser session cookie. Neither the request body nor an extra header selects the team.

The [HTTPS command](../../examples/invitations/cmd/api/) verifies one Bearer access token before dispatch. The [authorization tests](../../tests/authorization.md) and [independent release](../../tests/data.md#durable-invitations) use disposable issuer keys and PostgreSQL data. A product supplies its API origin, issuer and token profile, account links, membership administration and recovery window. Enable automatic retries only after verifying recovery across instances with that configuration.

## Create an invitation

Creating an invitation requires both `invitations.create` and `invitations.get` scopes and active membership with permission to invite and read. Before submitting, save the original input and generate one random, nonzero UUID for this action. Keep the same key across a double click or an interrupted submission. Send one `Idempotency-Key` with literal double quotes around the UUID.

```http
POST /v1/invitations HTTP/1.1
Host: app.example.test
Authorization: Bearer <access-token>
Idempotency-Key: "30000000-0000-4000-8000-000000000001"
Content-Type: application/json
Content-Length: 29

{"email":"alex@example.test"}
```

In a browser let the transport set the host and length. Send one uncompressed UTF-8 JSON object of at most 4,096 bytes including whitespace. A deployment can set a lower limit. Exceeding either limit returns 413 `too_large`, including for chunked uploads. Use a single `application/json` content type with optional `charset=utf-8`. Omit `Content-Encoding`.

The only member is `email`, a nonempty string containing one bare address without a display name. Duplicates, extra fields, `null`, wrong types, malformed UTF-8 and trailing documents fail validation. The example permits the `example.test` domain, ignoring domain case for this permission check. A valid address outside it returns 403 before creation or replay. Preserve the exact address spelling for retries.

```http
HTTP/1.1 201 Created
Content-Type: application/json; charset=utf-8
Cache-Control: no-store
Location: /v1/invitations/2155b307-ffc6-4d60-90e6-dfc62701be85

{"id":"2155b307-ffc6-4d60-90e6-dfc62701be85"}
```

A complete 201 confirms the invitation, its saved decision and any selected local job or publication obligation committed together. Broker confirmation, subscriber processing and email delivery are separate outcomes. Save the server-issued ID and open the relative path. The operation key and invitation ID have different purposes.

## Read the current invitation

```http
GET /v1/invitations/2155b307-ffc6-4d60-90e6-dfc62701be85 HTTP/1.1
Host: app.example.test
Authorization: Bearer <access-token>
```

Use the returned canonical lowercase nonzero UUID verbatim. Omit the body, chunked framing, query and operation key. Even an empty chunked body is invalid.

```http
HTTP/1.1 200 OK
Content-Type: application/json; charset=utf-8
Cache-Control: no-store

{"id":"2155b307-ffc6-4d60-90e6-dfc62701be85","email":"alex@example.test"}
```

GET requires the `invitations.get` scope and active membership with read permission. Losing only the permission to invite leaves this read available. Missing scope returns 403 before ID validation. The direct service checks membership first too. The portal rejects a malformed ID with 400 before contacting the owner for a membership check. After admission, only the author can read a visible invitation in the selected team. Another author's, another team's, hidden and missing invitations all return the same 404. This includes a revocation committed before the final [visibility query](../../examples/invitations/internal/svc/invitation.go).

GET returns the current representation. If a read fails transiently, retry the read with valid access and a bounded delay. Keep the known ID. A failed read does not require another creation.

## Recover a submission

Keep the original path, key, input, account and team together. An access token can be renewed for the same caller. While a write is uncertain, never substitute a new key. Stop and ask the owner to reconcile if the key is lost, the caller or team changes, the replay window expires or history is unavailable. A failed retry cannot undo an earlier write.

Both routes check authentication and required token scopes before parsing the key, body or ID. POST checks the key before reading the body. The direct HTTP service also checks current membership before parsing. The [RPC portal](../../examples/invitations/rpc/README.md) validates HTTP syntax before contacting the owner. A caller with the required scopes can therefore receive 400 for a malformed key even after membership has been revoked. A valid request still requires current permission at the owner before any business operation or replay.

An early rejection with an unread HTTP/1.x body closes the connection. Protected successes and problems carry `Cache-Control: no-store`. The health probes `/livez` and `/readyz` remain accessible without a token.

Each replay must [recheck access to the original invitation](../../examples/invitations/internal/svc/replay.go) before comparing addresses. If access has been revoked, POST returns 403 even for a different permitted address. Restoring access within the replay window allows the same intent to recover the original 201, ID and `Location`. Another account or team cannot retrieve that decision with the same key. The product owns intent equality and retention.

The [PostgreSQL writer](../../examples/invitations/internal/svc/postgres.go) scopes a key to the team, account and `invitations.create`. Version 1 compares the exact decoded email string, including case. A permitted matching retry returns the saved ID with status 201 and the original relative path. The example keeps decisions for the lifetime of the database and never recycles a key. An unreadable decision requires reconciliation. Suspend submissions if a restore may have lost history. An empty lookup alone cannot detect that loss.

Application errors use `application/problem+json`. Match the numeric `status` to the HTTP status, choose the action by `code` and display localized text. For example, a lost commit acknowledgement can produce this response.

```json
{"status":500,"code":"outcome_unknown","title":"Retry only the original request with the same operation key"}
```

| HTTP | Code | Client action |
| --- | --- | --- |
| 400 | `invalid_request` | Correct the ID, key, headers, JSON or address before submitting. |
| 401 | `unauthorized` | Expect `WWW-Authenticate: Bearer`. A rejected token can include `error="invalid_token"`. Renew access within the original scope. |
| 403 | `forbidden` | The action, team, recipient or replay was denied. Stop and hide prior results. |
| 404 | `not_found` | Check the path and ID. Treat a missing or hidden invitation alike and clear the displayed result. |
| 405 | `method_not_allowed` | Use a method from `Allow`. HEAD carries no body. |
| 408 | `request_timeout` | The upload did not finish in time. Keep the same submission and key. |
| 409 | `idempotency_in_progress` | The same intent is confirmed in progress. Wait before retrying. Lock delay alone is insufficient evidence. |
| 413 | `too_large` | Reduce the body size. |
| 415 | `unsupported_media_type` | Check the single JSON content type and remove content coding. |
| 422 | `idempotency_payload_mismatch` | The key belongs to a different intent. Recover the original input. Starting another action requires a user decision. |
| 500 | `internal` | Reconcile a POST. An unclassified failure or handler deadline leaves the write unconfirmed. |
| 500 | `outcome_unknown` | The owner cannot confirm commit, even if a deadline also expired. Show a pending result and recover the original submission. |
| 502 | `invalid_reply` | Discard partial data from a required call. Reconcile a POST and wait for correction. |
| 503 | `unavailable` | The server is full or draining. Back off and limit attempts. |
| 503 | `dependency_unavailable` | A required dependency is unavailable. Back off and limit attempts. |
| 504 | `timeout` | A required call exceeded its deadline without an uncertain commit. Back off and limit attempts. |

A browser cancellation, broken connection or gateway error can leave no complete JSON response. Treat the POST as unconfirmed. Read by ID when known. Recover a missing decision only with the original submission under the owner's replay policy.

## Browser placement

Serve the application and API on the same scheme, host and port. Use relative URLs. After a complete 201 with a valid ID, construct `/v1/invitations/{id}` on the trusted origin if JavaScript cannot read `Location`. Never forward credentials to an arbitrary returned URL. Keep addresses, tokens, keys and bodies out of client analytics.

Only a separate origin needs a CORS policy. Assign one owner to allow the exact application origin, GET and POST, and the `Authorization`, `Idempotency-Key` and `Content-Type` headers. Handle permitted OPTIONS preflights before authentication. Expose `Location`, `WWW-Authenticate` and `Allow`, including on errors. Verify accepted and denied preflights and script access to headers and problems in a real browser before selecting that deployment.
