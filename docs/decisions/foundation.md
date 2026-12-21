# Local runtime decisions

The template maintainers own these defaults under [ADR 001](001-go-zero.md) and [ADR 003](003-distribution.md). The scope is isolated Unix development with trusted local processes, static and parameterized HTTP routes and unary RPC. Revisit the defaults with the [failure tests](../../tests/foundation.md) when changing a pin or enabling an exporter, authenticated ingress, multiple backends or durable work.

## Integration with the stack review

The [technology register](../technology.md) records the first-release design. The [pins](../../dev/README.md) and service settings implement the local subset. Buf owns shared bindings. goctl generates HTTP routes and types and RPC dispatch. Run `buf lint api/proto` to reject streaming RPCs under the [unary policy](../../buf.yaml). The server rejects streams at runtime. Service authors own handler registration, dependency wiring, the operation, readiness and recovery.

HTTP inputs include title and version metadata. OpenAPI conversion and comparison, authenticated production trust, exporters and infrastructure are separate work. The controls below describe the current local profile.

## What starts

Use go-zero [conf](https://github.com/zeromicro/go-zero/blob/v1.11.0/core/conf/config.go) and its validator hook. The service config embeds a [small typed profile](../../internal/platform/local/config.go). Required YAML fields have no implicit fallback. Construct the framework configuration from validated fields. This keeps optional exporters, remote writers, registry settings, reflection and extra listeners out of the input surface. Treat configuration files as trusted. Unknown YAML keys do not enable features.

[local.Load](../../internal/platform/local/config.go) checks YAML for a single mapping, duplicate keys and ambiguous case variants of top-level names and `Peer.Target`. It passes the same bytes to `conf.LoadFromYamlBytes` for typed decoding and validation. Direct `conf.Load` allowed a later duplicate `MaxBytes` to replace the first limit. Keep the [loader cases](../../internal/platform/local/config_test.go) with the server settings. Other file formats go through `conf.Load`.

| Setting | Local rule |
| --- | --- |
| Profile | Exactly `local`. Standalone, Quotes and Rates are anonymous. No secret, principal or fixed credential is installed. |
| ListenOn, Peer.Target | Canonical `127.0.0.1:port`, port 1–65535. Give every local listener a distinct address. Quotes uses 8080, Rates 8081 and Standalone 8082. When a peer moves, set `Peer.Target` on each caller to its actual listener. |
| TimeoutMillis | 100–2000 ms. Default API 1000, RPC 500. |
| Peer.TimeoutMillis | Required for an API with a client. At least 25 ms and at most the parent timeout minus 50 ms. Default 400. Each call reserves 50 ms from the actual [remaining budget](../patterns/research/timeout-budget.md#working-backwards-from-the-deadline) too. |
| MaxBytes | 256–1048576 inclusive. Default 4096 for the HTTP body or each uncompressed unary message in either direction. Separate HTTP and gRPC header controls. |
| MaxConcurrent | 1–1024 admitted handlers per process, default 32. Liveness stays available. This is not a TCP connection limit. |
| Ticker worker | The [image probe](../../dev/internal/probe/plan_test.go) accepts `IntervalMillis` from 100 to 60000 for a periodic worker with no listener. One-shot recovery commands have a separate lifecycle. |

Supply a different file with `-f`. Startup rejects invalid profiles and limits before listening. The validated local addresses are the actual socket destinations. Loopback provides no service identity. Do not reverse-proxy the example to other machines. Before adding a protected operation provide a trusted issuer, required credentials, verified peer TLS and explicit authorization. Check authentication and operation access before reading a protected body. Test resource access separately before disclosing a result or replay.

## Transport decisions

| Native behavior inspected | Local decision and evidence |
| --- | --- |
| [REST routing and chain](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/engine.go) | Keep the go-zero router, generated registration, tracing, Prometheus hooks and timing metrics. Use `Server.Use` for uniform admission and completion. Keep health on the same socket. Use the 404 hook for unknown paths. |
| [Method selection](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/router/patrouter.go) | The router matches cleaned paths and computes `Allow` but omits it from the custom 405 callback. The `WithRouter` adapter lets go-zero set the header and defers only its bare 405 to write a traced problem. Matched routes and the 404 handler get the original writer, so a handler can send its own 405. |
| [Body check](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/handler/maxbyteshandler.go) and [httpx](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/httpx/requests.go) | A length check misses chunked oversize. Read through MaxBytesReader at the operation boundary after access checks. Disable automatic decompression. Accept one JSON object with optional UTF-8 charset, no content coding. [encoding/json/v2](https://pkg.go.dev/encoding/json/v2) rejects duplicates and invalid UTF-8. Require exact names and reject unknowns. Publish a fresh value only on success. Required pointer fields reject null or absence and preserve zero. |
| [REST limits](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/handler/maxconnshandler.go) and [timeout](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/handler/timeouthandler.go) | Native limits are per route with bare status codes and URI logging. Share one go-zero syncx limit across handlers. Reject overload with 503. Keep the permit and context until synchronous work returns. Detached timeout work would outlive admission and client teardown. StartWithOpts sets read and header timeouts, an extra 500 ms for writing, 30 s idle and header bounds. Local development uses fixed admission without adaptive CPU shedding. |
| [zrpc server](https://github.com/zeromicro/go-zero/blob/v1.11.0/zrpc/server.go) | Keep registration, health Check, tracing, Prometheus and graceful stop. A synchronous unary interceptor limits handlers across connections, returns ResourceExhausted on overflow, sanitizes errors and panics, and handles cancellation. The handler deadline starts after decoding. Connection handshake, 8 KiB header list, message and per-connection stream limits apply separately. No streaming, including health Watch. |
| [zrpc client](https://github.com/zeromicro/go-zero/blob/v1.11.0/zrpc/client.go) | Use one direct endpoint on a nonblocking zrpc connection. Set `BalancerName` to `grpc.PickFirstBalancerName` so zrpc constructs the service config for the [single-address client](../../internal/platform/peer/client.go). An empty name selects p2c. Disable proxy use, resolver service config and configured retries. Transport reconnect and gRPC transparent retries before processing remain possible. No application retry loop or exactly-once guarantee. A late reply cannot extend the caller deadline. |
| [Circuit breakers](../patterns/research/circuit-breaker.md) | No route, server or client breaker in this bounded local profile. A route outage must not block local work. A separate local experiment after 200 failed calls per method saw 4/100 post-recovery unary successes with the native client breaker and 100/100 without it. These are observations, not probabilities. The committed test verifies a burst, local success and 16 successful lookups after readiness returns. Reassess per dependency for production. |

Use [public problems](../../api/foundation.md) without raw input, panic values, addresses or upstream text. A failure before commit can produce a 500. Abort a partially written response after a panic. Malformed HTTP framing can be rejected by the network server before a route runs. A disconnected caller may receive nothing.

[Standalone](../../services/standalone/internal/handler/doublehandler.go) uses [web.Error](../../internal/platform/web/json.go) directly. A process-wide httpx error handler takes precedence over a local callback and can replace the problem media type or disclose the cause. The first wrapped error with `HTTPStatus() int` selects a public status. An absent or unsupported status yields 500 `internal`. Services choose more specific outcomes such as `outcome_unknown` before this fallback.

Reserve 408 for a body read that hits the connection deadline. After a successful upload, a handler that returns without a response on cancellation or deadline expiry gets the same 500 `internal` fallback as other unclassified failures. Log the request context status separately so operators can distinguish cancellation from timeout. Preserve the service's response, including a 504 for an expired required peer and a write's explicit outcome. HTTP and unary RPC each use a server-wide syncx permit until the handler exits, including after deadline expiry or panic.

This REST profile enforces `TimeoutMillis` and `MaxBytes` for the process. Native timeout and size middleware are disabled. Route annotations alone have no effect here. Exercise the mounted route with an incomplete upload, delayed application work and a chunked body over the limit.

### Request binding

At route registration create `bind := web.Bind[Request]()` once. In the handler call `bind(w, r, maxBytes, &req)` and return immediately on false. For an operation without a request type use `web.NoBody(w, r)`. For a JSON-only type use `web.Decode`. A metadata-only operation rejects an announced or chunked body before `httpx.Parse`. Native parsing calls a local `Validate` once and falls back to the global validator when the local method is absent.

For mixed requests, `ParseForm` can merge query and body. Pass it only the URL and an empty body. Keep `ParsePath` and `ParseHeaders` on the original request. The JSON type excludes metadata because JSON otherwise accepts exported Go field names. The [loopback test](../../internal/platform/web/binding_test.go) exercises the mounted routes, middleware, source separation and validation.

## Signals and recovery

The HTTP integration passes only the registered method, route template, protocol and permitted trace context to the native trace handler. The go-zero router accepts fixed names for rejected routes through its router extension point. This avoids collecting request targets, client addresses and arbitrary headers, including on 404 and 405. A recorded-span test covers these paths. [Worker shutdown](../architecture/messaging/operations.md#startup-and-shutdown) also requires closing admission, joining registered work and observing broker closure before releasing dependencies.

Use one logx JSON completion event per HTTP or unary handler, with status, trace and span identifiers. The RPC code describes the handler outcome. A send can still fail after that point. Disable the native HTTP dump and recovery logs and the RPC payload, duration and recovery logs. Use the supported trace handlers with only W3C TraceContext propagation. Strip external parent and state at HTTP ingress, start a fresh unsampled trace, and propagate to the peer. Keep telemetry destinations empty. No exporter, scrape endpoint or collector runs. The native [404 tracer](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/engine.go) can use raw paths. Require fresh redaction tests on recorded spans before enabling sampling or export.

`GET /livez` means the process can respond. `GET /readyz` also requires admission and the dependencies of the operations the service promises to handle. Each application chooses its own check. Use the appropriate typed RPC client for a required peer. A health check alone cannot establish that the peer implements the method or returned a valid business result.

* [Standalone](../../services/standalone/cmd/standalone/main.go) doubles values locally. It stays ready without a peer.
* [Quotes](../../services/quotes/internal/svc/servicecontext.go) requires a bounded Rates health check for paid quotes. During a [Rates outage](../../tests/contract/foundation_test.go), readiness and paid requests return 503. A direct free quote still succeeds. The client reconnects when Rates returns on the configured address.
* Orders can [replay a saved decision](../../tests/e2e/messaging_test.go) with Catalog down. New dependent work fails. [Readiness](../../tests/e2e/messaging_readiness_test.go) checks actual read access to the replay columns and lookup keys. A successful database ping or a valid request key alone cannot establish that capability.

### Shutdown

[proc](https://github.com/zeromicro/go-zero/blob/v1.11.0/core/proc/shutdown.go) owns SIGINT and SIGTERM for servers and long-running workers. Set only `WaitTime` once at startup. An early-signal race build exposed a read concurrent with writes to `WrapUpTime` in 1.11.0. At expiry proc re-sends the original signal. Another signal subscription can intercept it. A supervisor can still issue SIGKILL independently.

**Servers.** Stop admission on `proc.Done()`, allow the default one-second wrap-up, then let [REST](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/internal/starter.go) or [zrpc](https://github.com/zeromicro/go-zero/blob/v1.11.0/zrpc/internal/rpcserver.go) drain within the four-second process budget. REST waits for the active handlers before returning from `StartWithOpts`. Register `defer server.Stop()` before deferring ServiceContext cleanup so clients and pools close while logx still accepts diagnostics. This also runs cleanup on a bind panic. If server creation returns an error, close the context immediately and join both errors. Parallel shutdown listeners cannot express this dependency order. Handlers must honor cancellation. There is no recovery for forced termination of transient work.

The [signal handler](https://github.com/zeromicro/go-zero/blob/v1.11.0/core/proc/signals.go) registers asynchronously. A signal in the first moments of startup can precede registration. Exercise graceful shutdown after observing readiness.

**Durable workers.** Cancel the worker context from `proc.Done()` at signal receipt. River's three-second wait includes its soft stop. An admitted Inbox handler has two seconds including acknowledgement. The [process rehearsal](../../tests/e2e/messaging_shutdown_test.go) has a six-second external limit. The Orders worker and Audit subscriber allow five and four seconds respectively, including one second for broker closure and one second for remaining cleanup. A blocked pool can exhaust the process budget. On `jobs.ErrDrainTimeout` exit immediately because active executors may still use the dependencies. Recover through durable records and redelivery.
