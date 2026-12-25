# Local foundation verification

## Reproduce

Go `1.27.5` from repo root (committed bindings, loopback ports; first module-cache use needs network):

```sh
go test -race -count=1 ./examples/standalone/internal/handler ./internal/platform/web ./examples/invitations/...
go test -race -count=1 ./tests/contract ./examples/rpc/...
```

See [verification plan](README.md). Enabling `-race` on `go test` does not instrument separate child binaries built by a test.

## What to inspect

| Case | Decisive checks |
| --- | --- |
| [Standalone](../examples/standalone/internal/handler/operation_test.go) | `POST /v1/double` `5 -> 10`; mutating multiplier to `3` in a [disposable copy](../docs/development/README.md#use-a-pattern-in-a-product) fails on `15`. |
| [HTTP deadlines](../internal/platform/web/server_test.go) | Delayed headers + streamed body during auth (complete upload runs once; withheld final byte -> `408`, 0 ops); socket reset mid-reply checks 1 completion + span. |
| [Invitations](../examples/invitations/internal/handler/operation_test.go) | Generated Auth registration, create/read, pre-decode denial, replay, revocation; counts calls/effects separately against [HTTP contract](../docs/contracts/invitations.md) (products verify issuer, grants, tx, recovery). |
| [Quotes & Rates](contract/foundation_test.go) | Quotes starts before Rates (`live 200`, `ready 503`, paid fails `<1s`, free quote & Standalone return `10`); Rates restart recovers paid calls twice on same Quotes proc. |
| [Controlled RPC](contract/peer_test.go) | Held paid call checks deadline, overload, disconnect RPC cancel; `SIGTERM` closes Quotes listener pre-reply, finishes quote, exits cleanly. |
| [Protected HTTP](contract/protected_test.go) | `web.NewProtected` + `identity.Bearer` without separate readiness probe (reject, unavailable trust, internal error); unknown paths, `405` (`Allow` only on `405`), bad input with/without creds; shared admission limit (slot release, cancel, timeout, `SIGTERM` drain); Bearer challenge, denial route span, 1 completion/req. |

See [data checks](data.md) (DB loss + stateless neighbor) and [Orders replay](e2e/README.md) (saved replies during peer loss).

## Named service clients

Follow [failure policy](../docs/architecture/service-clients/README.md) and [RPC example](../examples/rpc/README.md):

* [Calculations](../examples/rpc/calculations/cmd/calculations/process_test.go): final quote needs both peers; losing Catalog preserves partial preview; cancels unneeded work, restores on same conn, completes admitted op post-listener-close.
* [DNS](contract/peer_dns_test.go) & [TLS](contract/peer_tls_test.go): reconnects at new address under same identity, rejects wrong peer (local resolver timing ≠ deployment bound).
* [Orders](../examples/messaging/orders/internal/logic/draft_test.go): reserves persistence budget; [mounted route](../examples/messaging/orders/integration/handler/) checks lookup timeout + concurrent winner; [rehearsal](e2e/messaging_test.go) checks replay with Catalog offline.

## Protected runtime

[Decisions](../docs/decisions/foundation.md#protected-transports) · [Operator inputs](../docs/operations/README.md#protected-service-runtime) · [Adoption](../docs/development/README.md)

Verify [Invitations over HTTPS](../examples/invitations/integration/) via [authorization checks](authorization.md) and the [independently built API](data.md#durable-invitations).

## Verify a browser integration

Serve page + both API paths on one loopback origin from an [independent copy](../docs/development/README.md) with test-only identity:

* Confirm JS reads `201` + relative `Location`, `GET`s `200` with matching ID/email and parses `401` + Bearer challenge without token.
* Hold first `201`, cancel fetch, resubmit same input/key -> matching results and 1 record. Hide `Location` on a separate action -> JS opens ID path with 1 `GET`, 0 extra `POST`s. Separate origins need [CORS checks](../docs/contracts/invitations.md#browser-placement).
* [`browser-confirm`](../examples/browser-confirm/) is append-only (new confirmation per submit) and cannot demonstrate Invitations replay.

## Limits

Beyond [disposable boundaries](README.md#test-ownership): no supported historical release pair yet, local schema checks do not prove mixed-version compatibility, OpenAPI conversion/comparison remain future work ([foundation decisions](../docs/decisions/foundation.md)).
