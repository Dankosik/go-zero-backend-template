# Local foundation verification

## Reproduce

Use Go 1.27.5 from the repository root. The committed bindings are sufficient for these checks. They use local processes and loopback ports. First use of the Go module cache needs download access.

```sh
go test -race -count=1 ./examples/standalone/internal/handler ./internal/platform/web ./examples/invitations/...
go test -race -count=1 ./tests/contract ./examples/rpc/...
```

See the [verification guide](README.md) for all test layers. Enabling the race detector on a test does not automatically instrument separate executables it builds.

## What to inspect

| Case | Intervention and decisive observations |
| --- | --- |
| [Standalone handler](../examples/standalone/internal/handler/operation_test.go) | Send 5 to `POST /v1/double` and expect 10. Change the multiplier to 3 in a [disposable copy](../docs/development/README.md#use-a-pattern-in-a-product). The same assertion must fail on 15. |
| [HTTP deadlines and responses](../internal/platform/web/server_test.go) | Delay the headers, then send the body separately while access checks run. A complete upload reaches the operation once. Withhold the final byte and check for 408 with zero operations. Reset the socket during a large reply and inspect the single completion and recorded span. |
| [Invitations](../examples/invitations/internal/handler/operation_test.go) | Exercise generated Auth registration, creation, retrieval, denial before decoding, replay and revocation. Verify response fields and counts of business calls and effects separately. The test model covers the [HTTP contract](../docs/contracts/invitations.md). A product must verify its issuer, permissions, transaction and concurrent recovery independently. |
| [Quotes and Rates](contract/foundation_test.go) | Start Quotes before Rates. Quotes stays live, returns 503 for readiness and fails a paid request within a second. A free quote succeeds. Standalone stays ready and returns 10. Start Rates, stop it and restore it at the same address. Paid requests recover twice on the original Quotes process. |
| [Controlled RPC](contract/peer_test.go) | Hold a paid request at Rates. Verify the deadline, overload rejection and cancellation of the RPC when the caller disconnects. In a separate request, send SIGTERM to Quotes, wait until the listener closes and release the reply. The original caller gets the full quote and the process must exit cleanly. |
| [Protected HTTP](contract/protected_test.go) | Check `web.NewProtected` authentication and `identity.Bearer` without a separate readiness probe, including rejection, unavailable trust and internal errors. Exercise unknown paths, unsupported methods and invalid requests with and without credentials, then exhaust the shared admission limit and verify slot release, client cancellation, handler timeout and SIGTERM drain while an admitted request is in flight. Check the Bearer challenge, `Allow` only on 405, the route span on a denial and one completion per request. |

[Data checks](data.md) cover loss of required database access alongside a stateless neighbor. [Orders replay](e2e/README.md) exercises the separate case where saved responses remain available during peer loss. Those checks use disposable infrastructure.

## Named service clients

Follow the [failure policy](../docs/architecture/service-clients/README.md) and [RPC example](../examples/rpc/README.md). Check each dependency separately.

* [Calculations](../examples/rpc/calculations/cmd/calculations/process_test.go) needs both replies for a final quote. Losing Catalog alone still allows a partial preview. Verify cancellation of unnecessary work, restoration on the same connection and completion of an admitted operation after the listener closes.
* [DNS changes](contract/peer_dns_test.go) should allow reconnection at a new address without changing the configured identity. [TLS checks](contract/peer_tls_test.go) reject the wrong peer. Local resolver timing cannot establish a deployment recovery bound.
* [Orders](../examples/messaging/orders/internal/logic/draft_test.go) leaves time to save the decision. Check the [mounted route](../examples/messaging/orders/integration/handler/) with disposable dependencies for a timed-out lookup and a concurrent winner. The [process rehearsal](e2e/messaging_test.go) checks authorized replay with Catalog offline.

## Protected runtime

[Decisions](../docs/decisions/foundation.md#protected-transports) · [Operator inputs](../docs/operations/README.md#protected-service-runtime) · [Independent adoption](../docs/development/README.md)

Exercise [Invitations over HTTPS](../examples/invitations/integration/) with the [authorization checks](authorization.md), then verify the [independently built API](data.md#durable-invitations). Observe startup failure with invalid trust, loss of a required grant, rejection of unverified credentials and recovery. Confirm database sessions close after a late bind failure and after draining admitted work. Inspect actual responses and committed rows alongside redacted logs.

## Verify a browser integration

Use the [independent copy](../docs/development/README.md) with a test-only identity. Serve a page and both API paths on one loopback origin. Check that JavaScript reads 201 and the relative `Location`, then gets 200 with the same ID and email. Omit the token and parse the 401 problem and Bearer challenge.

Hold the first 201 before it reaches the page. Cancel the fetch, resubmit the same input and key and compare both creation results and the number of records. For a separate action hide `Location` from the script and confirm that it opens the ID path with one GET and no extra POST. This checks client recovery against a model. Only a separate-origin deployment requires the [CORS checks](../docs/contracts/invitations.md#browser-placement).

The separate [browser confirmation example](../examples/browser-confirm/) records a new confirmation per submission. It cannot demonstrate Invitations replay.

## Limits

Local checks cannot qualify a target host, production capacity, identity, TLS, durable delivery, monitoring export, image builds, hosted CI or deployment. There is no supported historical release pair yet. The local schema comparison does not establish mixed-version compatibility. OpenAPI conversion and comparison remain future work. Review [recovery and trust limits](../docs/decisions/foundation.md) before extending the profiles.
