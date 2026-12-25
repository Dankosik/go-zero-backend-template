# ADR 012 — Service runtime, transport, and lifecycle defaults

## Decision

Establish fail-closed, bounded runtime defaults across HTTP servers, unary gRPC services, and background workers while preserving go-zero conventions where they help ([ADR 001](001-go-zero.md)):

* **Strict startup configuration:** Validate typed configuration files completely before opening listeners or pools—rejecting unknown, duplicate, or case-ambiguous keys at every depth and disabling implicit framework exporters, reflection, or extra listeners. Unwind partially opened dependencies in reverse order on startup failure.
* **Protected versus local transports:** Isolate anonymous plaintext listeners strictly to loopback development profiles. Protected services require verified TLS/mTLS (enforcing modern TLS, explicit trust roots, and exact non-wildcard peer identity checks), emit `no-store` cache headers on protected responses, and verify trust readiness before accepting traffic.
* **Admission and validation order:** Authenticate and authorize callers before parsing protected request bodies; enforce server-wide synchronous concurrency limits, bounded request/message sizes, and strict JSON decoding at operation boundaries. Close unread HTTP/1.x connections on early rejection so slow uploads cannot consume drain budgets.
* **Deadline budgets with completion reserve:** Propagate request cancellation and cap every outbound peer call with the shorter of its per-peer limit and the remaining parent deadline minus an explicit completion reserve for local persistence and response writing. Skip outbound calls when remaining budget is exhausted; run independent reads concurrently and cancel peers when a mandatory read fails.
* **No default route-wide circuit breakers:** Avoid route-level breakers on mixed write/replay paths so a downstream outage never blocks authorized local idempotent replays; protect dependencies with explicit concurrency caps and timeouts instead, adding per-dependency breakers only with measured evidence.
* **Accurate health probes:** Separate liveness (the process responds and bypasses admission/drain) from readiness (admission is open and required dependencies can execute real operations—not mere pings). Optional caches and telemetry collectors never fail service readiness.
* **Ordered graceful shutdown:** On termination signal, immediately withdraw readiness and close admission, wait within a bounded drain budget for admitted requests or worker tasks to settle (escalating to cooperative cancellation if the budget expires), then release outbound clients, flush telemetry concurrently under a bounded deadline, and close database pools last. Supervisor grace periods must exceed the process shutdown budget plus ingress withdrawal time.

## Trade-offs and reversal triggers

* Enforcing strict HTTP/1.1 TLS or synchronous admission limits favors predictable drain and memory bounds over maximum multiplexing; re-qualify protocol negotiation, stream cancellation, and drain behavior before enabling HTTP/2 or streaming RPCs.
* One attempt per outbound client call leaves retry ownership at a single explicit layer; add retries only for safe reads or idempotent operations within remaining request budget.

[Architecture](../architecture/README.md) · [Graceful shutdown study](../patterns/research/graceful-shutdown.md) · [Timeout budget study](../patterns/research/timeout-budget.md)
