# P1.4 · Calling two services from one operation

[Roadmap](../../roadmap.md#p1-create-a-protected-resource) · [Source ownership](../../decisions/003-distribution.md) · [Runtime decisions](../../decisions/foundation.md) · [RPC example](../../../examples/rpc/README.md)

[Calculations](../../../examples/rpc/calculations) opens one native gRPC connection per peer via [`peer/rpcclient`](../../../internal/platform/peer/rpcclient/client.go), choosing required replies, budgets and omissions ([checks](../../../tests/foundation.md#named-service-clients)). Use RPC across data, release or trust boundaries; pass Go functions directly in a monolith. Invitations needs no extra service here.

## Client responsibilities

* **[Quotes](../../../examples/rpc/quotes/internal/svc/servicecontext.go):** [`rpcclient.ConnectLocal`](../../../internal/platform/peer/rpcclient/client.go) + unary health; [adapter](../../../examples/rpc/quotes/internal/clients/rates.go) checks presence/tier; [logic](../../../examples/rpc/quotes/internal/logic/quotelogic.go) checks bounds and fee. Free quotes skip RPC; zero paid amount still calls Rates.
* **Transport & tests:** [Config](../../../internal/platform/runtime/config.go) and [peer server](../../../internal/platform/peer/server.go) bounds live in [runtime decisions](../../decisions/foundation.md#transport-decisions); keep [process](../../../tests/contract/foundation_test.go) and [failure](../../../tests/contract/peer_test.go) tests.
* **[Orders](../../../examples/messaging/orders/internal/logic/draft.go):** Checks authorized saved decision before Catalog; [mounted test](../../../examples/messaging/orders/integration/handler/draft_test.go) covers [Orders HTTP outcomes](../messaging/contracts.md#http-outcomes-for-orders) and concurrent winners.
* **Identities:** P1.1 owns [strict YAML](../../../internal/platform/runtime/load.go), endpoints, mTLS and shutdown; P1.5 owns user authentication. Keep workload and user identities separate.

## One operation, two policies

[Calculations](../../../examples/rpc/calculations/cmd/calculations/main.go) calls [Rates.GetRate](../../../examples/rpc/api/proto/rates/v1/rates.proto) and [Catalog.GetOffer](../../../examples/rpc/api/proto/catalog/v1/catalog.proto) for `POST /final` and `POST /preview`, preserving [Quotes API](../../contracts/foundation.md#request-a-quote).

| Input or failure | Final | Preview |
| --- | --- | --- |
| Both answer for tier and product | 200 amount, rate, fee | Same |
| Rates unavailable | 503 `dependency_unavailable` | Same |
| Catalog unavailable | 503 `dependency_unavailable` | 200 verified rate + `missing: "catalog"` |
| Catalog exceeds call budget | 504 `timeout` | Same partial result while live |
| Rates exceeds call budget | 504 `timeout` | Same |
| Either returns unusable data | 502 `invalid_reply` | Same |
| Both unavailable | 503 `dependency_unavailable` | Same |

* **Status mapping:** Only explicit `Unavailable` or deadline allows omitting Catalog. Sanitized `ResourceExhausted` is ambiguous (busy peer vs oversize reply) → 502 on both routes. Per [P1.3 problems](../../contracts/foundation.md#http-problems): 408 upload expiry, 503 `unavailable` admission/drain on new routes, 500 `outcome_unknown` uncertain commit even past deadline (disconnected callers may get nothing). Quotes keeps `unavailable` for Rates loss absent a contract decision.
* **Validation & example:** Check presence, matching tier/product ID, rate/amount bounds, currency and offer revision before math. Priority 250 bps + 12,345 USD minor units → fee 308. Catalog-unavailable preview returns `{"rate_bps":250,"missing":"catalog"}` (omits amount/fee so missing ≠ confirmed zero).
* **Partial-data rule:** Omit only independent display data; unverified connections supply nothing. If Catalog authentication fails and transport reports unavailability, preview may still return the independently verified rate. Never infer missing price, discount, permission or identity; keep denials/conflicts explicit; never fall back to local math after RPC failure.

## Wiring and ownership

Give each consumer a typed `Peers` struct (`Peers.Rates`, `Peers.Catalog`, or both). Startup enforces [P1.1 strict validation](../../decisions/foundation.md#what-starts) (trust required even for optional network peers; unreachable valid peers start nonblocking; plaintext stays loopback-only).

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

Generate clients via [Buf](../../../dev/README.md); `ServiceContext` closes connections in reverse order (joining errors) and adapters map replies to domain values so operations accept direct Go lookups (no registries, installers or extra generators per [ADR 003](../../decisions/003-distribution.md)):

```go
caller := rpcclient.Caller{ListenOn: server.ListenOn, TimeoutMillis: server.TimeoutMillis, MaxBytes: server.MaxBytes}
rates, err := rpcclient.ConnectTLS("rates", caller, rpcclient.Target{Target: c.Peers.Rates.Target, TimeoutMillis: c.Peers.Rates.TimeoutMillis}, c.WorkloadTLS, c.Peers.Rates.ServerName)
if err != nil {
    return nil, err
}
catalog, err := rpcclient.ConnectTLS("catalog", caller, rpcclient.Target{Target: c.Peers.Catalog.Target, TimeoutMillis: c.Peers.Catalog.TimeoutMillis}, c.WorkloadTLS, c.Peers.Catalog.ServerName)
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

### Address changes and service identity

* **Dialing:** [`rpcclient`](../../../internal/platform/peer/rpcclient/client.go) calls [`grpc.NewClient`](https://pkg.go.dev/google.golang.org/grpc@v1.86.0#NewClient) without `core/proc` or `zrpc`: `passthrough:///host:port` (validated IPv4/IPv6), `dns:///host:port` (DNS), default `pick_first`. Prefer a stable VIP/address; balance per instance or use discovery only when exposed and needed.
* **Server identity:** TLS 1.3, mounted CA, workload key pair and [`rpctls`](../../../internal/platform/peer/rpctls/tls.go) (`grpc.WithTransportCredentials`), [`WithAuthority`](https://pkg.go.dev/google.golang.org/grpc@v1.86.0#WithAuthority) matching the expected TLS name. Keep chain/hostname checks and require exact non-wildcard DNS SAN via [`VerifyConnection`](https://pkg.go.dev/crypto/tls@go1.27.5#Config).
* **Caller identity:** Require verified client certificates (`grpc.Creds`), derive identity from TLS, enforce peer trust before work (P1.6 owns method/resource authorization; workload certificates grant no user rights).
* **Rotation:** [`dns_resolver.go#L209-L240`](https://github.com/grpc/grpc-go/blob/v1.86.0/internal/resolver/dns/dns_resolver.go#L209-L240) waits for a new resolution request after success; its [30s minimum interval](https://github.com/grpc/grpc-go/blob/v1.86.0/internal/resolver/dns/dns_resolver.go#L50-L52) sets no recovery upper bound, so DNS updates alone may not move live connections. Verify replacements before retiring old endpoints; roll target/identity updates with old routes and trust active. Fixed age or recovery deadlines need workload evidence.

## Time, cancellation and writes

[HTTP ingress](../../../internal/platform/web/server.go) caps headers separately; access, upload and execution share `min(parent, HTTP timeout)` (write time never extends execution). For end time `D`, reserve `R` for completion:

```text
RPC stage ends at D − R
each RPC ends at min(stage end, now + peer limit, any shorter operation cap)
local completion uses the original request context ending at D
```

* **Budgets:** Use `rpcclient.WithReserve(ctx, R)` for the read stage; never dispatch on cancellation or exhausted stage. Default 50 ms reserve applies only outside a reserved stage (never subtracted twice). Cap optional reads via `context.WithTimeout(stageCtx, limit)` (a cap implies no reserve). Peers may shorten deadlines.
* **Examples** (products size their own): Quotes 1,000 ms HTTP / 400 ms Rates client / 500 ms Rates server; Orders 900 ms completion reserve; Calculations 50 ms response reserve + 120 ms Catalog cap.
* **Concurrency & retries:** Run independent reads concurrently; mandatory failure cancels peers, joins both and keeps the causal error (parent cancel ends both; optional timeout never cancels mandatory). Hold admission slot until completion. One attempt (`WithDisableRetry`, `WithDisableServiceConfig`, no default breaker on mixed path); [transparent transport retries](https://pkg.go.dev/google.golang.org/grpc@v1.86.0#WithDisableRetry) and reconnects remain possible; extra retries need one owner, remaining time and a safe operation.
* **Writes:** Check access and stored intent first; run business reads only on a miss, before the transaction. On lookup failure while live, repeat Orders' concurrent-winner check (return matching authorized decision without rewriting). Post-dispatch commit timeouts need [reconciliation](../../../internal/platform/idempotency/README.md).

## Readiness and recovery

Liveness checks responsiveness; readiness covers admission and routed operations (unary health cannot validate business data; keep Quotes and Orders policies separate).

| Condition | Live | Ready | Observable work |
| --- | --- | --- | --- |
| Two-peer example, both up | 200 | 200 | Both calculations succeed |
| Catalog down, Rates up | 200 | 200 | Preview returns rate; final refuses |
| Rates down | 200 | 503 | Paid refuses; direct free Quotes succeeds |
| Orders, Catalog down, readable replay | 200 | 200 | Authorized replay succeeds; fresh work refuses |
| Drain before listener close | 200 | 503 | New work refuses; admitted calls finish |

Load balancers may eject unready instances even when direct free requests work; match readiness to routed promises and test through that layer. On `TERM`, withdraw readiness, stop intake, join handlers, then close clients while logging works ([shutdown](../../decisions/foundation.md#shutdown)).

Interrupt and restore `Peers.Rates` and `Peers.Catalog` individually; repeat [process test](../../../examples/rpc/calculations/cmd/calculations/process_test.go) with real settings, identities and routing. Under [ADR 007](../../decisions/007-release.md), infrastructure owns DNS, routing, certificates, rotation and rollout: keep CA overlap during rotation, roll back image/settings/route/credentials together, never disable verification, preserve durable decisions and obligations.

## For the next session

* **P1.6:** Implemented in [`delegation`](../../../internal/platform/delegation/README.md) ([Invitations RPC](../../../examples/invitations/rpc/README.md), [Booking RPC](../../../examples/booking/rpc/README.md)); keep `ServiceOnly` callers free of `delegation` and `identity`.
* **P1.7:** Keep business lookups outside transactions, skip on authorized replay; preserve parent budget, winning decision and `outcome_unknown` precedence; recheck rights before disclosure; replay-store loss affects readiness.
* **P1.8:** Separate peer latency from commit, cancellation, budget exhaustion, dependency refusal, bad data and partial success; attribute DNS/TLS causes only with direct evidence; bound peer/method names; test redaction of addresses, keys, payloads and raw errors before export ([ADR 006](../../decisions/006-observability.md)).
