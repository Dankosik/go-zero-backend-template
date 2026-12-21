# Local runtime decisions

The template maintainers own these defaults under [ADR 001](001-go-zero.md) and [ADR 003](003-distribution.md). The scope is isolated Unix development with trusted local processes, static HTTP routes and unary RPC. Revisit the defaults with the [failure tests](../../tests/foundation.md) when changing a pin or enabling an exporter, authenticated ingress, multiple backends or durable work.

## Integration with the stack review

The [technology register](../technology.md) records the first-release design. The [pins](../../dev/README.md) and service settings implement the local subset. Buf owns shared bindings. goctl generates HTTP routes and types and RPC dispatch. Service authors own the operation and its readiness policy. HTTP inputs include title and version metadata. OpenAPI conversion and comparison, authenticated production trust, exporters and infrastructure are separate work. The controls below describe the current local profile.

## What starts

Use go-zero [conf](https://github.com/zeromicro/go-zero/blob/v1.11.0/core/conf/config.go) and its validator hook. The service config embeds a [small typed profile](../../internal/platform/local/config.go). Required YAML fields have no implicit fallback. Construct the framework configuration from validated fields. This keeps optional exporters, remote writers, registry settings, reflection and extra listeners out of the input surface. Treat configuration files as trusted. Unknown YAML keys do not enable features.

| Setting | Local rule |
| --- | --- |
| Profile | Exactly `local`. Standalone, Quotes and Rates are anonymous. No secret, principal or fixed credential is installed. |
| ListenOn, Peer.Target | Canonical `127.0.0.1:port`, port 1–65535. Distinct from each other. No wildcard, DNS, registry, proxy or URL. Default API 8080, RPC 8081, reference standalone 8082. |
| TimeoutMillis | 100–2000 ms. Default API 1000, RPC 500. |
| Peer.TimeoutMillis | Required for an API with a client. At least 25 ms and at most the parent timeout minus 50 ms. Default 400. Each call reserves 50 ms from the actual [remaining budget](../patterns/research/timeout-budget.md#working-backwards-from-the-deadline) too. |
| MaxBytes | 256–1048576 inclusive. Default 4096 for the HTTP body or each uncompressed unary message in either direction. Separate HTTP and gRPC header controls. |
| MaxConcurrent | 1–1024 admitted handlers per process, default 32. Liveness stays available. This is not a TCP connection limit. |
| Ticker worker | The [image probe](../../dev/internal/probe/plan_test.go) accepts `IntervalMillis` from 100 to 60000 for a periodic worker with no listener. One-shot recovery commands have a separate lifecycle. |

Supply a different file with `-f`. Startup rejects invalid profiles and limits before listening. The validated local addresses are the actual socket destinations. Loopback provides no service identity. Do not reverse-proxy the example to other machines. Before adding a protected operation provide a trusted issuer, required credentials, verified peer TLS and explicit authorization. Check authentication and operation access before reading a protected body. Test resource access separately before disclosing a result or replay.

## Transport decisions

| Native behavior inspected | Local decision and evidence |
| --- | --- |
| [REST routing and chain](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/engine.go) | Keep the go-zero router, generated registration, tracing, Prometheus hooks and timing metrics. Use `Server.Use` for uniform admission and completion. Keep health on the same socket. Use supported 404 and 405 hooks. A custom 405 must supply Allow for the current static routes. Parameterized paths require revisiting this rule. |
| [Body check](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/handler/maxbyteshandler.go) and [httpx](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/httpx/requests.go) | A length check misses chunked oversize. Read through MaxBytesReader at the operation boundary after access checks. Disable automatic decompression. Accept one JSON object with optional UTF-8 charset, no content coding. [encoding/json/v2](https://pkg.go.dev/encoding/json/v2) rejects duplicates and invalid UTF-8. Require exact names and reject unknowns. Publish a fresh value only on success. Required pointer fields reject null or absence and preserve zero. |
| [REST limits](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/handler/maxconnshandler.go) and [timeout](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/handler/timeouthandler.go) | Native limits are per route with bare status codes and URI logging. Share one go-zero syncx limit across handlers. Reject overload with 503. Keep the permit and context until synchronous work returns. Detached timeout work would outlive admission and client teardown. StartWithOpts sets read and header timeouts, an extra 500 ms for writing, 30 s idle and header bounds. Local development uses fixed admission without adaptive CPU shedding. |
| [zrpc server](https://github.com/zeromicro/go-zero/blob/v1.11.0/zrpc/server.go) | Keep registration, health Check, tracing, Prometheus and graceful stop. A synchronous unary interceptor limits handlers across connections, returns ResourceExhausted on overflow, sanitizes errors and panics, and handles cancellation. The handler deadline starts after decoding. Connection handshake, 8 KiB header list, message and per-connection stream limits apply separately. No streaming, including health Watch. |
| [zrpc client](https://github.com/zeromicro/go-zero/blob/v1.11.0/zrpc/client.go) | Use the generated gRPC client on one nonblocking direct zrpc connection. Use gRPC's single-address selection, no proxy, resolver service config, configured retries or application retry loop. Transport reconnect and gRPC transparent retries before processing remain possible. No exactly-once guarantee. A late reply cannot extend the caller deadline. |
| [Circuit breakers](../patterns/research/circuit-breaker.md) | No route, server or client breaker in this bounded local profile. A route outage must not block local work. A separate local experiment after 200 failed calls per method saw 4/100 post-recovery unary successes with the native client breaker and 100/100 without it. These are observations, not probabilities. The committed test verifies a burst, local success and 16 successful lookups after readiness returns. Reassess per dependency for production. |

Use [public problems](../../api/foundation.md) without raw input, panic values, addresses or upstream text. A failure before commit can produce a 500. Abort a partially written response after a panic. Malformed HTTP framing can be rejected by the network server before a route runs. A disconnected caller may receive nothing.

## Signals and recovery

The HTTP integration passes only the registered method, route template, protocol and permitted trace context to the native trace handler. The go-zero router accepts fixed names for rejected routes through its router extension point. This avoids collecting request targets, client addresses and arbitrary headers, including on 404 and 405. A recorded-span test covers these paths. [Worker shutdown](../architecture/messaging/operations.md#startup-and-shutdown) also requires closing admission, joining registered work and observing broker closure before releasing dependencies.

Use one logx JSON completion event per HTTP or unary handler, with status, trace and span identifiers. The RPC code describes the handler outcome. A send can still fail after that point. Disable the native HTTP dump and recovery logs and the RPC payload, duration and recovery logs. Use the supported trace handlers with only W3C TraceContext propagation. Strip external parent and state at HTTP ingress, start a fresh unsampled trace, and propagate to the peer. Keep telemetry destinations empty. No exporter, scrape endpoint or collector runs. The native [404 tracer](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/engine.go) can use raw paths. Require fresh redaction tests on recorded spans before enabling sampling or export.

`GET /livez` means the process can respond. `GET /readyz` also requires admission and the dependencies of the operations the service promises to handle. Each application chooses its own check.

* [Standalone](../../services/standalone/cmd/standalone/main.go) doubles values locally. It stays ready without a peer.
* [Quotes](../../services/quotes/internal/svc/servicecontext.go) requires a bounded Rates health check for paid quotes. During a [Rates outage](../../tests/contract/foundation_test.go), readiness and paid requests return 503. A direct free quote still succeeds. The client reconnects when Rates returns on the configured address.
* Orders can [replay a saved decision](../../tests/e2e/messaging_test.go) with Catalog down. New dependent work fails. [Readiness](../../tests/e2e/messaging_readiness_test.go) checks actual read access to the replay columns and lookup keys. A successful database ping or a valid request key alone cannot establish that capability.

[proc](https://github.com/zeromicro/go-zero/blob/v1.11.0/core/proc/shutdown.go) owns SIGINT and SIGTERM. Stop admission on proc.Done, allow the default one-second wrap-up, then let [REST](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/internal/starter.go) or [zrpc](https://github.com/zeromicro/go-zero/blob/v1.11.0/zrpc/internal/rpcserver.go) drain. Close the API client after StartWithOpts returns. Stop closes logging. Avoid writing WrapUpTime on 1.11.0. An early-signal race build exposed a read concurrent with proc.Setup. Set only WaitTime to four seconds including wrap-up. The framework re-sends the termination signal if work fails to exit. Handlers must honor cancellation. There is no recovery for forced termination of transient work.
