# Quote and rate contracts

The [Quotes HTTP API](../../examples/rpc/quotes/quotes.api) calculates a fee without storing a quote.
The [Rates RPC](../../examples/rpc/api/proto/rates/v1/rates.proto) supplies the paid rates. Neither
operation creates a charge or requires a customer identity.

## Disposable data API

[Notes](../../examples/notes/) runs only as an isolated test fixture. Its process supplies a test space and actor and reads current permission before decoding each protected request, including a replay. A missing grant returns 403. The fixture supplies no identity mechanism for real traffic. Quotes, Rates and Standalone keep their existing contracts.

* `POST /v1/notes/get` takes one positive `id` and returns the current title and revision from the primary. A missing row returns 404.
* `POST /v1/notes/display` accepts the same shape. With a cache and trusted clock it can show an older public title within the [declared limit](../patterns/cache-aside.md); without a cache it stays mounted in bounded primary `cache_bypass` mode. Responses send `Cache-Control: no-store`. It can return 503 under admission pressure. A cache outage alone leaves the API ready.
* `POST /v1/notes/rename` takes a positive `id`, a positive `expected` revision below the maximum signed 64-bit integer, a nonzero lowercase canonical UUID `op` and a UTF-8 `title` of 1–512 bytes without NUL. Keep the key and exact input before sending. A success returns 200 with the accepted revision. A later successful change cannot alter that reply.
* A revision conflict or reused key with a different input returns 409 `conflict`. Resource refusal returns 503. A known timeout can return 504. A lost commit reply returns 500 `outcome_unknown` while HTTP still works. After this response or a lost transport, reconcile at the primary and use only the identical request and key. Ordinary 500 remains `internal`.

## Bind a request by source

In the [mounted price example](../../internal/platform/web/binding_test.go), `GET /v1/prices/42?units=2` with `X-Region: na` reads `42` from `path`, `2` from `form` and `na` from `header`. Send no body. A repeated scalar `units` uses the first nonempty value. Missing required metadata, invalid numbers and a body on a bodyless request return 400 before logic runs.

The fixture's PATCH also requires one JSON object with a nonnegative `value`. Only body fields are JSON members. Values in the route, query and headers cannot be replaced by JSON, including by using a Go field name. The same size and representation rules apply as for Quotes. A protected operation checks access before binding any body.

For `POST /v1/reservations` send `room` in the JSON body and omit query parameters. Both the [Booking API](../../examples/booking/internal/handler/reservations.go) and [delegating portal](../../examples/booking/rpc/portal/portal.go) check the caller's read and write scopes first. The direct API also checks office membership. If those checks pass, query parameters return `400 invalid_request` without creating a reservation or consuming the operation key. The portal rejects the request before exchanging the token.

## Request a quote

Send `POST /v1/quotes` with `Content-Type: application/json` and one uncompressed UTF-8 JSON object.
Each of the three fields must appear exactly once, with the spelling shown.
Unknown fields, nulls and trailing values are invalid. `amount_cents` must be a
JSON integer from 0 through 1,000,000,000 inclusive. An explicit zero requests a
zero fee. Omitting the amount is an error.

| `source` | `tier` | Rate in basis points | Who supplies the rate |
| --- | --- | ---: | --- |
| `local` | `free` | 0 | Quotes |
| `remote` | `standard` | 100 | Rates |
| `remote` | `priority` | 250 | Rates |

Quotes rejects other combinations before making an RPC. The free tier works
while Rates is offline. Both paid tiers require a valid reply from Rates, even
when the amount is zero.

```json
{"source":"remote","tier":"priority","amount_cents":12345}
```

On success, Quotes returns HTTP 200 and echoes the validated fields. It computes
`fee_cents` by multiplying `amount_cents` by `rate_bps` and dividing by 10,000,
rounding down to whole cents. All five fields appear even when their value is zero.

```json
{"source":"remote","tier":"priority","amount_cents":12345,"rate_bps":250,"fee_cents":308}
```

## Look up a paid rate

The unary RPC `/rates.v1.RatesService/GetRate` takes only the requested tier.
Rates rejects missing or unsupported tiers with `INVALID_ARGUMENT`. It returns
the same tier and its rate in basis points. Both messages use proto3 `optional`
for presence tracking. The contract requires every declared field.

Rates owns the paid rate values in the table. Quotes checks that both reply
fields are present, that the tier matches the request and that the rate is
between 1 and 10,000 inclusive. It propagates cancellation and bounds the
lookup by the remaining request deadline. A failed lookup never substitutes
the free tier.

## HTTP problems

Errors use `application/problem+json`. The numeric `status` matches the HTTP
status. Branch on `code`. The `title` is a short public description and excludes
internal errors and addresses. A HEAD response has no body. A refusal before
upload can close the HTTP/1.1 connection without waiting for the body.

The table covers the shared vocabulary. Each operation chooses its applicable
codes. See [Invitations](invitations.md) for Bearer authentication, operation
keys and recovery after a lost response. Quotes and Standalone remain anonymous.

| HTTP status | `code` | Meaning |
| ---: | --- | --- |
| 400 | `invalid_request` | The body, path parameters or required inputs such as an operation key violate the contract. |
| 401 | `unauthorized` | Authentication is missing or invalid. Invitations sends a Bearer challenge in `WWW-Authenticate`. |
| 403 | `forbidden` | The caller lacks current permission for the action or object. |
| 404 | `not_found` | No route matches the path or the requested resource was not found. |
| 405 | `method_not_allowed` | The path matches a static or parameterized route for other methods. `Allow` lists each matching method once, in any order. |
| 408 | `request_timeout` | The connection read deadline expired before the server received the complete request body. |
| 409 | `conflict`, `version_conflict` | The operation reports a conflict. Notes uses `conflict` for both a revision conflict and an inconsistent replay. |
| 409 | `idempotency_in_progress` | The operation confirmed that the same intent is still running. |
| 413 | `too_large` | The request body exceeds MaxBytes (4,096 bytes by default, inclusive, including whitespace). |
| 415 | `unsupported_media_type` | The request does not declare a supported JSON media type. |
| 422 | `idempotency_payload_mismatch` | The key is already bound to another intent. |
| 500 | `internal` | Internal failure, including a handler that returns without a response after cancellation or expiry of its own deadline. |
| 500 | `outcome_unknown` | The owner cannot confirm whether the write committed. Preserve the original request and key. |
| 502 | `invalid_reply` | A required dependency returned an unusable reply, including an incomplete, mismatched or out-of-range rate. |
| 503 | `unavailable` | Admission is full, shutdown has started or Rates is unavailable. |
| 503 | `dependency_unavailable` | An operation such as Invitations reports that a required dependency is unavailable. |
| 504 | `timeout` | A required call such as the rate lookup exceeded its deadline. An uncertain commit takes precedence. |

A disconnected caller may receive no response. A handler can still report a known result after its context ends. For writes, follow the operation's recovery rules. A generic failure or lost response does not establish whether a write committed.

## Standalone calculation

The [independent API](../../examples/standalone/standalone.api) takes one required signed 32-bit integer at `POST /v1/double`. It returns twice that value as a signed 64-bit result. The same strict JSON rules apply. Both API operations are anonymous, stateless and safe to repeat. Neither uses an idempotency key.
