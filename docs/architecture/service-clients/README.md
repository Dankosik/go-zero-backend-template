# P1.4 · Calling two services from one operation

[Implementation tasks](tasks.md) · [Roadmap](../../roadmap.md#p1-create-a-protected-resource) · [Source ownership](../../decisions/003-distribution.md) · [Runtime decisions](../../decisions/foundation.md)

**Proposed design.** Keep zrpc and generated unary clients. Connect once per named peer. Let each operation decide which answers it needs, how long it can wait and what the caller may use if one answer is missing. The existing transport handles one local peer. The gaps are in named configuration, the time left for local work, network identity and verification of a whole group of images.

Use RPC when another service owns the data, ships independently or controls access across a trust boundary. Within a monolith pass ordinary Go functions to the same operation. Copy only the selected source, settings, contract inputs and tests into the product. The agent writes the business rules and wiring. Invitations needs no extra service for this exercise.

## Baseline and scope

The reviewed [main revision `c5b2af7`](https://github.com/Dankosik/go-zero-backend-template/tree/c5b2af7d05ee0477285eb053baebe1edcf4fd79a) includes [two changes since 63926c8](https://github.com/Dankosik/go-zero-backend-template/compare/63926c8...c5b2af7). PR #195 added Go author guidance. PR #196 supplied the P1.3 HTTP deadline and protected operation example. The [simplification results](../../roadmap.md#integration-and-exit) describe earlier runs.

* [Quotes](../../../services/quotes/internal/svc/servicecontext.go) creates a native connection with [peer.Connect](../../../internal/platform/peer/client.go), builds a Rates client and checks unary health. The [adapter](../../../services/quotes/internal/clients/rates.go) checks response presence and tier. The [operation](../../../services/quotes/internal/logic/quotelogic.go) checks the range and calculates the fee. The free path returns before lookup. Even a zero paid amount requires Rates.
* [Local settings](../../../internal/platform/local/config.go) restrict both sides to canonical loopback. The [server](../../../internal/platform/peer/server.go) enforces message and concurrency limits, caps handler duration, rejects streams and sanitizes errors. Keep the [process tests](../../../tests/contract/foundation_test.go) and [controlled failure tests](../../../tests/contract/peer_test.go).
* [Orders](../../../tests/adoption/testdata/messaging/services/orders/internal/logic/draft.go) already looks for a saved decision before Catalog. Its reserve calculation works, but its adapter loses a deadline error after dispatch. The [Orders HTTP contract](../messaging/draft.md#http-outcomes-for-orders) distinguishes that timeout from unavailability.

P1.1 owns trusted runtime inputs and shutdown. P1.5 owns end-user authentication. Neither was complete on the reviewed main. Parallel runtime work already contained a strict YAML loader, endpoint validation and mutual TLS constructors. Recheck the integrated source before implementing. Reuse those owners and close only the remaining gaps.

## One operation, two policies

Use the existing [Rates.GetRate](../../../api/proto/rates/v1/rates.proto) and [Catalog.GetOffer](../../../tests/adoption/testdata/messaging/api/proto/catalog/v1/catalog.proto) in a disposable adoption test. Keep Catalog under test ownership. The example below uses two test routes. It leaves the public [Quotes API](../../../api/foundation.md#request-a-quote) unchanged.

| Input or failure | Final calculation | Preview |
| --- | --- | --- |
| Both answer for the requested tier and product | 200 with amount, rate and fee | Same complete result |
| Rates unavailable | 503 `dependency_unavailable` | Same refusal |
| Catalog unavailable | 503 `dependency_unavailable` | 200 with verified rate and `missing: "catalog"` |
| Catalog exceeds its call budget | 504 `timeout` | Same partial result while the request is live |
| Rates exceeds its call budget | 504 `timeout` | Same refusal |
| Either service returns unusable data | 502 `invalid_reply` | Same refusal |
| Both unavailable | 503 `dependency_unavailable` | Same refusal |

For a priority rate of 250 basis points and an offer of 12,345 USD minor units the fee is 308. If Catalog is unavailable the entire preview response is `{"rate_bps":250,"missing":"catalog"}`. Omit amount and fee. Validate presence, matching tier and product ID, rate and amount bounds, currency and offer revision before calculation. The client must be able to distinguish a missing amount from a confirmed zero.

Only independent display data can be omitted. An unverified connection supplies no data. If Catalog cannot authenticate and the transport reports unavailability, the preview may still show the independently verified rate. No missing price, discount, permission or identity can be inferred for a decision that needs it. Keep denials and business conflicts explicit. Never switch to a local calculation after RPC failure.

Follow [P1.3 problems](../../../api/foundation.md#http-problems). Reserve 408 for upload expiry, 503 `unavailable` for admission or drain on the new routes, and 500 `outcome_unknown` for an uncertain commit even when the deadline has passed. A disconnected caller may receive nothing. Existing Quotes also uses `unavailable` for Rates loss. Changing that published behavior requires a separate contract decision.

## Wiring and ownership

Give each consumer a typed `Peers` struct. Quotes needs only `Peers.Rates`. Orders needs only `Peers.Catalog`. The two-peer fixture selects both. This illustrative network configuration uses P1.1's runtime inputs. Actual names and mount paths come from the deployment owner.

```yaml
Peers:
  Rates:
    Target: rates.backend.svc:8443
    ServerName: rates.backend.internal
    TimeoutMillis: 400
  Catalog:
    Target: catalog.backend.svc:8443
    ServerName: catalog.backend.internal
    TimeoutMillis: 400
WorkloadTLS:
  CAFile: /run/identity/ca.pem
  CertFile: /run/identity/service.pem
  KeyFile: /run/identity/service.key
```

Validate required names, endpoint syntax, bounds, trust and key pairs before opening the listener. Reject missing, unknown or ambiguous peer fields, including case variants. Require trust even for an optional network client. An unreachable but correctly configured peer allows nonblocking startup. Keep plaintext confined to the explicit isolated loopback path.

Use [Buf and the pinned plugins](../../../api/README.md#regenerate-a-binding) for the two typed clients. The following illustrates the product's composition root. The runtime supplies validated inputs to the connection constructor. Keep the exact constructor signature aligned with P1.1.

```go
rates, err := peer.ConnectTLS(server, c.Peers.Rates.Peer, c.WorkloadTLS, c.Peers.Rates.ServerName)
if err != nil {
    return nil, err
}
catalog, err := peer.ConnectTLS(server, c.Peers.Catalog.Peer, c.WorkloadTLS, c.Peers.Catalog.ServerName)
if err != nil {
    return nil, errors.Join(err, rates.Close())
}
return &ServiceContext{
    Rates:       ratesv1.NewRatesServiceClient(rates),
    Catalog:     catalogv1.NewCatalogServiceClient(catalog),
    ratesConn:   rates,
    catalogConn: catalog,
}, nil
```

Here each named setting embeds the runtime's peer address and timeout. The context owns both connections and closes them in reverse order, joining errors. Consumer adapters translate wire responses into domain values. The same operation can take direct Go lookups with no transport imports. Avoid a client registry, an installer, a second generator or an ongoing dependency on this repository.

### Address changes and service identity

* **Where to connect.** For the existing local path keep direct `Endpoints`. For a network DNS name build `Target: dns:///host:port` from the validated address and leave `Endpoints` empty. [zrpc 1.11.0](https://github.com/zeromicro/go-zero/blob/v1.11.0/zrpc/config.go#L93-L100) prefers endpoints and [uses DialContext](https://github.com/zeromicro/go-zero/blob/v1.11.0/zrpc/internal/client.go#L121-L127), whose [grpc-go 1.86.0 default scheme](https://github.com/grpc/grpc-go/blob/v1.86.0/clientconn.go#L278-L287) is passthrough. Prefer a stable service address or VIP and `pick_first`. Consider balancing over individual instances or existing platform discovery only when the deployment exposes them and needs it.
* **Who must answer.** Use TLS 1.3, the mounted trust bundle, a workload key pair and [zrpc transport credentials](https://pkg.go.dev/github.com/zeromicro/go-zero@v1.11.0/zrpc). Set [WithAuthority](https://pkg.go.dev/google.golang.org/grpc@v1.86.0#WithAuthority) from the same trusted expected name as TLS. Retain normal chain and hostname verification. Require the exact expected DNS SAN on the verified leaf through [VerifyConnection](https://pkg.go.dev/crypto/tls@go1.27.5#Config). A wildcard alone cannot establish that service identity.
* **Who called.** Use `grpc.Creds` on the server and require a verified client certificate. Derive the service identity from the verified TLS connection. Apply the configured peer trust policy before business work. P1.6 owns method and resource authorization. A workload certificate cannot confer a user's rights.
* **How to move.** [The DNS resolver](https://github.com/grpc/grpc-go/blob/v1.86.0/internal/resolver/dns/dns_resolver.go#L209-L240) waits for a new resolution request after success. Its [30-second minimum interval](https://github.com/grpc/grpc-go/blob/v1.86.0/internal/resolver/dns/dns_resolver.go#L50-L52) places no upper bound on recovery. DNS changes alone need not move an established connection. Bring up and verify the replacement before retiring the old endpoint. For a changed target or mounted identity, roll the same binary with updated inputs. Keep the old route and valid trust available during the transition. A fixed connection age or a recovery deadline needs workload evidence.

## Time, cancellation and writes

[HTTP ingress](../../../internal/platform/web/server.go) gives headers their own read limit. After headers, access checks, upload and execution share the earlier of the parent deadline and the HTTP processing limit. Extra socket write time does not extend the operation. For a bounded operation ending at D choose a single reserve R for the work after the reads.

```text
RPC stage ends at D − R
each RPC ends at min(stage end, now + peer limit, any shorter operation cap)
local completion uses the original request context ending at D
```

Use one stage helper such as `peer.WithReserve(ctx, R)`. Never dispatch on cancellation or an exhausted stage. Keep the default 50 ms caller reserve for ordinary calls outside a reserved stage. Inside the stage the interceptor applies the peer limit without subtracting the default again. A shorter preview limit uses `context.WithTimeout(stageCtx, limit)`. A cap alone must never claim that a reserve was applied. The remote handler can shorten its inherited deadline.

Quotes currently uses 1,000 ms for HTTP, 400 ms for Rates and 500 ms on the Rates server. Orders currently subtracts 850 ms and relies on the interceptor for 50 ms more. Replace that split with one explicit 900 ms reserve. These values describe examples. Products size the reserve for their own validation, local commit and response.

Run the two independent reads together. On mandatory failure cancel unnecessary work, wait for both calls to return and retain the causal error. Parent cancellation ends both. An optional timeout cannot cancel the mandatory call. Hold the admission slot through completion. Make one application attempt. Keep `WithDisableRetry` and `WithDisableServiceConfig`. Leave the mixed path free of a default breaker. [Transparent transport retries](https://pkg.go.dev/google.golang.org/grpc@v1.86.0#WithDisableRetry) and reconnects remain possible. Any additional retry needs one owner, remaining time and a safe operation.

For a protected write, check current access and compare the stored intent first. Only a genuine miss needs fresh business reads. Finish them before starting the local transaction. After a lookup failure, preserve Orders' second check for a concurrent winner while the parent is live. A matching authorized decision may be returned without repeating the write. A timeout after dispatch of a commit requires [reconciliation](../../../internal/platform/idempotency/README.md).

## Readiness, images and recovery

Liveness answers whether the process can respond. Readiness covers admission and the operations the deployment promises to route. Unary health cannot validate business data. Keep [Quotes and Orders policies](../../roadmap/p0/04-readiness.md) separate.

| Condition | Live | Ready | Observable work |
| --- | --- | --- | --- |
| Two-peer example with both available | 200 | 200 | Both calculations succeed |
| Catalog down, Rates up | 200 | 200 | Preview still provides a rate, final refuses |
| Rates down | 200 | 503 | Paid paths refuse, direct free Quotes still succeeds |
| Orders with Catalog down and readable replay state | 200 | 200 | Authorized replay succeeds, fresh dependent work refuses |
| Drain before listener closure | 200 | 503 | New work refuses, admitted calls can finish |

A load balancer may remove an instance that fails readiness even when direct free requests still work. If the product promises routed local work during an outage, choose readiness accordingly and test through that routing layer. On TERM withdraw readiness, stop intake, join handlers within the shutdown budget and then release clients while logging still works.

[S03](../../roadmap/simplification/03-command-inventory.md) already represents a list of peer command IDs. The [configuration reader](../../../dev/repo/data.go) still resolves a single `Peer.Target`. The [probe plan](../../../dev/internal/probe/plan_test.go), [contract check](../../../dev/contracts.py) and [evidence reader](../../../dev/evidence.py) each reject a second peer. Selecting a single binary with `just build quotes` exercises a different path from [selecting image contexts](../../../dev/repo/context.go).

For the local fixture, match `Peers.Rates` to `rates/rates` and its listener, and `Peers.Catalog` to `catalog/catalog` and its listener. Compare the sorted IDs to imported bindings only after those checks. A sorted list alone cannot catch swapped addresses. Keep local inventory independent of production DNS. The [image check](../../../deploy/README.md#what-runs) must start all peers, interrupt each separately, verify service-owned operation expectations and bind each result to the tested image. The extra cost is one connection per selected configuration and another controlled process in the test group.

Under [ADR 007](../../decisions/007-release.md) the backend supplies contracts, settings, build inputs, probes and recovery instructions. Infrastructure owns DNS, listeners exposed to the network, routing, certificates, secret mounts, rotation, monitoring and rollout. Keep CA overlap during planned rotation. Restore the last compatible image, settings, route and valid credentials together on failure. Never disable verification to recover. Preserve durable decisions and obligations. Revert coupled inventory, configuration, probes and evidence readers together, then rebuild the group.

## Local observations and limits

These are historical observations from isolated copies of the reviewed revision on macOS arm64 with [Go 1.27.5 and the pinned modules](../../../go.mod). Experimental routes, certificates and test code were disposable. Reproduce the [acceptance cases](tasks.md) against the integrated implementation before changing roadmap status.

| Scope | Observed |
| --- | --- |
| Unmodified baseline | 32 Foundation test and subtest passes and eight focused passes including [caller reserve](../../../internal/platform/peer/client_test.go) and [Catalog budget](../../../tests/adoption/testdata/messaging/services/orders/internal/logic/draft_test.go). A new delayed Catalog control returned `ErrUnavailable` after about 400 ms with a live parent. The [handler](../../../tests/adoption/testdata/messaging/services/orders/internal/handler/draft.go) would map that to 503 absent a saved winner. This control exercised the lookup only. |
| Two generated clients | A race-instrumented Quotes process reached two distinct TCP fixtures over mTLS. Each recovered at its original address. Both saw HTTP cancellation. After TERM new work got 503, the accepted call returned 200 after listener closure and the process exited cleanly. New ports and the same binary produced a fee of 500 for 20,000. The free path added zero business or health calls. A separate direct Go module had no network or RPC dependency. |
| Failure controls | Wrong server identities, an unauthorized client, a wildcard-only certificate and an unrelated CA prevented business calls. Catalog timeout produced 504 for final and a partial preview. A mismatched product ID produced 502 on both routes. A separate in-memory replay test returned the stored response offline and denied it after revocation. Durable replay remains a separate store check. |
| Independent transport experiment | With a local UDP resolver, `round_robin`, a change from IPv4 to IPv6 and shutdown of the old server, an existing client reached the new server after 30.027 s. The polling test made 119 separate requests that returned 503. This measures one setup, with no bound on recovery. A 120 ms native timeout within a reserved stage stayed 120 ms. A proposed standalone cap helper consumed a short parent's entire 100 ms by suppressing its 50 ms reserve. Discard that helper. |
| Inventory and builds | The original loader accepted nested case variants in a trial `Peers` schema. Modified discovery selected three Linux contexts, rejected swapped addresses and kept Standalone independent. Three static Linux binaries compiled. The existing container plan reader and contract checker rejected two peers before Docker ran. |

Still open are verified two-peer images and their evidence reader, native Linux and hosted checks, the deployment's DNS and routing behavior, real identity rotation and recovery timing. The experiments establish no service-level objective.

## For the next session

* **P1.6** consumes a verified service identity separately from any delegated user. Authorize the method, action and target, including replay. Never forward raw Authorization, cookies or idempotency headers. Require explicit delegation for the recipient where needed.
* **P1.7** keeps business lookups outside the transaction and skips them on authorized replay. Preserve the parent budget, the winning decision and unknown-commit precedence. Recheck rights before disclosure. Loss of access to the replay store affects readiness.
* **P1.8** separates peer latency from local commit, cancellation, budget exhaustion, dependency refusal, bad data and partial success. Attribute DNS or TLS causes only with direct evidence. Use bounded peer and method names. Test redaction of addresses, keys, payloads and raw errors. If enabling [p2c statistics](https://github.com/zeromicro/go-zero/blob/v1.11.0/zrpc/internal/balancer/p2c/p2c.go#L184-L196), verify the effective [logx settings](https://github.com/zeromicro/go-zero/blob/v1.11.0/core/logx/logs.go#L275-L284) before export under [ADR 006](../../decisions/006-observability.md).
