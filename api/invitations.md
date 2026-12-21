# Invitations HTTP contract

[goctl input](../tests/adoption/invitations.api) · [Handlers](../tests/adoption/invitations/internal/handler/invitations.go) · [Mounted operation test](../tests/adoption/invitations/internal/handler/operation_test.go) · [Adopt the example](../docs/development/README.md#take-the-protected-operation)

An administrator invites a colleague and reads the invitation by ID. The [PostgreSQL exercise](../tests/data.md#durable-invitations) uses HTTPS, a disposable verifier and a durable write. The mounted operation test separately models replay in memory. A product supplies the API origin, access tokens, current permissions and replay policy. Keep automatic write retries disabled until the owner has verified recovery across instances.

## Create an invitation

Before submitting, save the original input and generate one random, nonzero UUID for this action. Keep the same key across a double click or an interrupted submission. Send one access token and one `Idempotency-Key` with literal double quotes around the UUID.

```http
POST /v1/invitations HTTP/1.1
Host: app.example.test
Authorization: Bearer <access-token>
Idempotency-Key: "30000000-0000-4000-8000-000000000001"
Content-Type: application/json
Content-Length: 29

{"email":"alex@example.test"}
```

In a browser let the transport set the host and length. Send one uncompressed UTF-8 JSON object of at most 4,096 bytes including whitespace. A deployment can set a lower limit. Exceeding either limit returns 413 `too_large`, including for chunked uploads. Use a single `application/json` content type with optional `charset=utf-8`. Omit `Content-Encoding`. The only member is `email`, a nonempty string containing one bare address without a display name. Exact spelling matters. Duplicates, extra fields, `null`, wrong types, malformed UTF-8 and trailing documents fail validation. The server derives the principal and organization from trusted information.

```http
HTTP/1.1 201 Created
Content-Type: application/json; charset=utf-8
Cache-Control: no-store
Location: /v1/invitations/2155b307-ffc6-4d60-90e6-dfc62701be85

{"id":"2155b307-ffc6-4d60-90e6-dfc62701be85"}
```

A complete 201 confirms creation. Email delivery is a separate operation. Save the server-issued ID and open the relative path. The operation key and invitation ID have different purposes.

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

GET returns the current representation. If a read fails transiently, retry the read with valid access and a bounded delay. Keep the known ID. A failed read does not require another creation.

## Recover a submission

Keep the original path, key, input, user and organization together. An access token can be renewed for the same caller. While a write is uncertain, never substitute a new key. Stop and ask the owner to reconcile if the key is lost, the caller or organization changes, the replay window expires or history is unavailable. A failed retry cannot undo an earlier write.

Both routes require authentication and current action permission before parsing the request. The health probes `/livez` and `/readyz` remain accessible without a token. The operation must check the target before a write or disclosure, including a target known only from a prior decision.

The [replay model](../tests/adoption/invitations/internal/handler/operation_test.go) returns the original 201, ID and `Location` for an authorized replay with the same intent. Another caller or organization cannot retrieve that decision with the same key. The model compares the decoded address within the caller, organization and create operation. The PostgreSQL fixture only enforces uniqueness within the caller and organization. Reusing the key can return `500 internal` without creating another row. P1.7 owns durable replay, intent equality and retention.

Application errors use `application/problem+json`. Match the numeric `status` to the HTTP status, choose the action by `code` and display localized text. For example, a lost commit acknowledgement can produce this response.

```json
{"status":500,"code":"outcome_unknown","title":"Retry only the original request with the same operation key"}
```

| HTTP | Code | Client action |
| --- | --- | --- |
| 400 | `invalid_request` | Correct the ID, key, headers, JSON or address before submitting. |
| 401 | `unauthorized` | Expect `WWW-Authenticate: Bearer`. A rejected token can include `error="invalid_token"`. Renew access within the original scope. |
| 403 | `forbidden` | Action or resource access was denied. Stop and hide prior results, including on replay. |
| 404 | `not_found` | Check the path and ID. The route or an accessible invitation was missing. |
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
