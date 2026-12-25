# Invitations HTTP contract

[goctl input](../../examples/invitations/invitations.api) · [Handlers](../../examples/invitations/internal/handler/invitations.go) · [Mounted test](../../examples/invitations/internal/handler/operation_test.go) · [Adopt](../development/README.md)

Admins create and read invitations by ID. [HTTPS command](../../examples/invitations/cmd/api/) and [Bearer example](../../examples/invitations/internal/svc/bearer.go) serve one configured team: verify one Bearer token pre-dispatch, map issuer/subject to an account and check current membership. Send one access token, no session cookies; neither body nor headers select team.

Protected responses send `Cache-Control: no-store`; `/livez`/`/readyz` stay unauthenticated; early rejection with an unread HTTP/1.x body closes the connection. [Authorization tests](../../tests/authorization.md) and [independent release](../../tests/data.md#durable-invitations) use disposable keys/PostgreSQL. Products own origin, issuer/token profile, account links, membership admin and recovery window; enable auto-retries only after verifying cross-instance recovery.

## Create an invitation

Requires `invitations.create` + `invitations.get` scopes and active invite/read membership. Save original input and generate one random nonzero UUID pre-send; reuse it across double-clicks/interruptions in `Idempotency-Key` with literal double quotes.

```http
POST /v1/invitations HTTP/1.1
Host: app.example.test
Authorization: Bearer <access-token>
Idempotency-Key: "30000000-0000-4000-8000-000000000001"
Content-Type: application/json
Content-Length: 29

{"email":"alex@example.test"}
```

Browsers set `Host`/`Content-Length`. Send one uncompressed UTF-8 JSON object `<=4,096` bytes including whitespace (deployments may lower this; exceeding either -> `413 too_large`, including chunked), single `application/json` (optional `charset=utf-8`), no `Content-Encoding`, under [strict JSON rules](foundation.md#request-a-quote).

Sole field `email`: nonempty bare address, no display name. Example permits `example.test` only (case-insensitive domain check); valid addresses outside it return `403` pre-creation/replay. Keep exact spelling for retries.

```http
HTTP/1.1 201 Created
Content-Type: application/json; charset=utf-8
Cache-Control: no-store
Location: /v1/invitations/2155b307-ffc6-4d60-90e6-dfc62701be85

{"id":"2155b307-ffc6-4d60-90e6-dfc62701be85"}
```

Complete `201` confirms atomic commit of invitation, saved decision and selected local job/publication obligation (broker ack, subscriber work, email delivery are separate). Save server-issued ID and open relative path; operation key != invitation ID.

## Read the current invitation

```http
GET /v1/invitations/2155b307-ffc6-4d60-90e6-dfc62701be85 HTTP/1.1
Host: app.example.test
Authorization: Bearer <access-token>
```

Use canonical lowercase nonzero UUID verbatim; omit body, chunked framing (even empty chunked fails), query params and operation key.

```http
HTTP/1.1 200 OK
Content-Type: application/json; charset=utf-8
Cache-Control: no-store

{"id":"2155b307-ffc6-4d60-90e6-dfc62701be85","email":"alex@example.test"}
```

Requires `invitations.get` scope and active read membership (losing invite right leaves `GET` open). Only the author reads a visible invitation in the selected team; foreign, other-team, hidden and missing invitations (including revocations committed pre-[visibility query](../../examples/invitations/internal/svc/invitation.go)) return uniform `404`. Retry transient `GET` errors with valid access, bounded delay and known ID rather than re-creating.

## Recover a submission

Keep path, key, input, account and team together (same-caller token renewal is safe); never substitute a new key while a write is uncertain. Reconcile with owner if key is lost, caller/team changes, replay window expires or history is unavailable; failed retries never undo earlier writes.

* **Validation order (direct HTTP vs RPC portal):** both routes check auth/token scopes (`403`) before parsing key/body/ID; `POST` checks key pre-body-read. Direct HTTP checks current membership pre-parse; [RPC portal](../../examples/invitations/rpc/README.md) validates HTTP syntax (`400` on bad key/body/ID) locally first — so a scoped caller with revoked membership can get `400` on bad syntax, while valid requests still require current owner permission before execution or replay.
* **Key scope, equality & retention ([postgres.go](../../examples/invitations/internal/svc/postgres.go), [replay.go](../../examples/invitations/internal/svc/replay.go)):** scoped to `(team, account, invitations.create)`; v1 compares exact decoded `email` (case-sensitive). Replays recheck original-invitation access *before* comparing addresses (`403` before `422`): revoked access -> `403` even for a different permitted address; restoring access within window recovers original `201`, ID and `Location`. Other accounts/teams cannot read that decision. Products own equality/retention; example keeps decisions for DB lifetime without key recycling. Unreadable decisions need reconciliation; suspend writes if restore may have lost history (empty lookup cannot prove completeness).

Errors follow [shared HTTP problems](foundation.md#http-problems) (`application/problem+json`: match `status`, branch on `code`, localize text), e.g. lost commit ack:

```json
{"status":500,"code":"outcome_unknown","title":"Retry only the original request with the same operation key"}
```

Invitations-specific client actions ([shared problems](foundation.md#http-problems) covers `400`/`405`/`408`/`413`/`415`/`502`):

| HTTP | `code` | Client action |
| ---: | --- | --- |
| 401 | `unauthorized` | Expect `WWW-Authenticate: Bearer` (rejected token may add `error="invalid_token"`). Renew within original scope. |
| 403 | `forbidden` | Action, team, recipient or replay denied. Stop and hide prior results. |
| 404 | `not_found` | Check path/ID; treat missing, foreign, hidden or revoked alike and clear displayed result. |
| 409 | `idempotency_in_progress` | Same intent confirmed running; wait before retrying (lock delay alone is insufficient). |
| 422 | `idempotency_payload_mismatch` | Key bound to another intent. Recover original input; new action requires user decision. |
| 500 | `internal` | Unclassified failure or handler deadline leaves `POST` unconfirmed; reconcile. |
| 500 | `outcome_unknown` | Commit unconfirmed even if deadline expired. Show pending state and recover original submission. |
| 503/504 | `unavailable`, `dependency_unavailable`, `timeout` | Full/draining, dependency down or required call timed out without uncertain commit. Back off and cap attempts. |

Browser cancel, broken connection, gateway error, `408` upload timeout or `502` (discard partial data) leaves `POST` unconfirmed: read by ID if known, else recover only with original submission/key under owner replay policy.

## Browser placement

Serve app and API on same scheme/host/port with relative URLs. After complete `201` with valid ID, build `/v1/invitations/{id}` on trusted origin if JS cannot read `Location`; never send credentials to arbitrary URLs; exclude addresses, tokens, keys and bodies from analytics.

Separate origins only need CORS: assign one owner allowing exact app origin, `GET`/`POST`, headers `Authorization`, `Idempotency-Key`, `Content-Type`; handle permitted `OPTIONS` preflights pre-auth; expose `Location`, `WWW-Authenticate`, `Allow` (including errors). Verify accepted/denied preflights and JS access to headers/problems in a real browser first.
