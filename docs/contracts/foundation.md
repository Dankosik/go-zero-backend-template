# Quote and rate contracts

[Quotes HTTP API](../../examples/rpc/quotes/quotes.api) computes fees without storing quotes; [Rates RPC](../../examples/rpc/api/proto/rates/v1/rates.proto) supplies paid rates. Neither creates a charge or requires customer identity.

## Disposable data API

[Notes](../../examples/notes/) runs only as an isolated test fixture (no real-traffic identity). It supplies a test space/actor and checks current permission before decoding every protected request, including replays (`403` on missing grant). Quotes, Rates and Standalone keep their contracts below.

* `POST /v1/notes/get`: positive `id`; returns current `title` and revision from primary (`404` if missing).
* `POST /v1/notes/display`: same shape. With cache + trusted clock may serve an older public title within [declared limit](../patterns/cache-aside.md); without cache runs in bounded primary `cache_bypass` mode. Sends `Cache-Control: no-store`, returns `503` under admission pressure, stays ready on cache-only outages.
* `POST /v1/notes/rename`: positive `id`, positive `expected` revision `< MaxInt64`, nonzero lowercase canonical UUID `op`, UTF-8 `title` (`1–512` bytes, no NUL). Save key and exact input before sending. `200` returns accepted revision; later changes cannot alter that reply.
* **Errors:** revision conflict or key reuse with different input returns `409 conflict`; refusal `503`; known timeout `504`; lost commit reply `500 outcome_unknown` while HTTP works (reconcile at primary after this or transport loss, retrying only identical request and key); ordinary 500 stays `internal`.

## Bind a request by source

* **Price fixture ([binding_test.go](../../internal/platform/web/binding_test.go)):** `GET /v1/prices/42?units=2` + `X-Region: na` binds `42` (`path`), `2` (`form`), `na` (`header`), no body. Repeated scalar `units` uses first nonempty value. Missing required metadata, invalid numbers or a body on a bodyless route return `400` pre-logic.
* **Fixture `PATCH`:** one JSON object with nonnegative `value`. Only body fields are JSON members; route/query/header values cannot be overridden via JSON (including Go field names). Uses Quotes size and strict JSON rules; protected operations check access pre-body-bind.
* **Booking `POST /v1/reservations`:** send `room` in JSON body, omit query parameters. [Booking API](../../examples/booking/internal/handler/reservations.go) and [delegating portal](../../examples/booking/rpc/portal/portal.go) check read/write scopes first (direct API also checks office membership). Query parameters then return `400 invalid_request` without reserving or consuming the key; portal rejects pre-token-exchange.

## Request a quote

`POST /v1/quotes` takes `Content-Type: application/json` and one uncompressed UTF-8 JSON object. Strict JSON rules: every field appears once with exact spelling; duplicates, unknown fields, `null` and trailing values fail. `amount_cents` is an integer `0..1,000,000,000` inclusive (`0` requests zero fee; omission fails).

| `source` | `tier` | Rate (bps) | Owner |
| --- | --- | ---: | --- |
| `local` | `free` | 0 | Quotes |
| `remote` | `standard` | 100 | Rates |
| `remote` | `priority` | 250 | Rates |

Other pairs fail pre-RPC. `free` works with Rates offline; paid tiers require a valid Rates reply even at `amount_cents = 0`.

```json
{"source":"remote","tier":"priority","amount_cents":12345}
```

`200` echoes validated fields with `fee_cents = floor(amount_cents * rate_bps / 10,000)` (whole cents); all five fields always appear even when `0`.

```json
{"source":"remote","tier":"priority","amount_cents":12345,"rate_bps":250,"fee_cents":308}
```

## Look up a paid rate

Unary `/rates.v1.RatesService/GetRate` takes only `tier` (missing/unsupported returns `INVALID_ARGUMENT`), returning `tier` + `rate_bps` (proto3 `optional` presence; every field required). Rates owns paid values. Quotes checks both fields present, `tier` matches and `rate_bps` is `1..10,000` inclusive, propagating cancel and bounding by remaining deadline; failed lookup never falls back to `free`.

## HTTP problems

Errors use `application/problem+json` (RFC 9457): numeric `status` matches HTTP status, branch on `code`, `title` is short public text (no internal errors/addresses). `HEAD` carries no body; refusal pre-upload may close HTTP/1.1 connections without reading the body.

Shared vocabulary (operations select applicable codes; see [Invitations](invitations.md) for Bearer auth, operation keys and recovery; Quotes/Standalone stay anonymous):

| HTTP | `code` | Meaning |
| ---: | --- | --- |
| 400 | `invalid_request` | Body, path parameters or required inputs (e.g., operation key) violate contract. |
| 401 | `unauthorized` | Missing/invalid auth. Invitations sends Bearer `WWW-Authenticate`. |
| 403 | `forbidden` | Caller lacks current permission for action or object. |
| 404 | `not_found` | Unmatched route or resource not found. |
| 405 | `method_not_allowed` | Path matches static/parameterized route for other methods; `Allow` lists each valid method once (any order). |
| 408 | `request_timeout` | Connection read deadline expired before complete body arrived. |
| 409 | `conflict`, `version_conflict` | Operation conflict (Notes uses `conflict` for revision conflicts and inconsistent replays). |
| 409 | `idempotency_in_progress` | Confirmed same intent still running. |
| 413 | `too_large` | Body exceeds `MaxBytes` (`4,096` bytes default, inclusive, including whitespace). |
| 415 | `unsupported_media_type` | Missing supported JSON media type. |
| 422 | `idempotency_payload_mismatch` | Operation key bound to another intent. |
| 500 | `internal` | Internal error, including handler returning without response after cancel or own deadline expiry. |
| 500 | `outcome_unknown` | Owner cannot confirm write commit. Preserve original request and key. |
| 502 | `invalid_reply` | Required dependency returned unusable reply (incomplete, mismatched or out-of-range rate). |
| 503 | `unavailable` | Admission full, shutdown started or Rates unavailable. |
| 503 | `dependency_unavailable` | Operation (e.g., Invitations) reports required dependency unavailable. |
| 504 | `timeout` | Required call (e.g., rate lookup) exceeded deadline. Uncertain commit takes precedence. |

Disconnected callers may get nothing; handlers can still report known outcomes after context end. For writes, follow operation recovery rules — generic errors or lost replies never prove commit or rollback.

## Standalone calculation

[Independent API](../../examples/standalone/standalone.api) `POST /v1/double` takes one required `int32` and returns twice that value as `int64` under strict JSON rules. Both Quotes and Standalone are anonymous, stateless, safe to repeat and use no idempotency key.
