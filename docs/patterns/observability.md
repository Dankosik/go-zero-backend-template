# Instrumentation

[Catalog](../../internal/platform/README.md) · [Monitoring and recovery](../operations/README.md)

Keep the [installed foundation](../decisions/foundation.md#signals-and-recovery) unsampled and exporter-free. In the [optional profile](../decisions/006-observability.md), use a single OTLP/HTTP path for application metrics and traces. Choose local OTLP logs or production stdout collection. Disable competing instrumentation and listeners. Verify the [source filters](../technology.md#owners-and-operations) on unmatched paths as well as successful requests.

Log fixed events with bounded fields. Exclude request bodies, authorization headers, raw keys, SQL values, job payloads and unfiltered dependency errors. Propagate approved trace context across calls and messages. Give each delivery attempt its own span. Keep per-request identifiers out of metric labels.

The platform supplies transport, pool, queue and runtime signals. Service owners define business outcomes and objectives. Test a linked request and message path, exporter outage, shutdown flush, duplicate instrumentation and absence of synthetic sensitive markers.

## Access outcomes

Call [`web.ObserveAccess(w, callerKind, reason)`](../../internal/platform/web/server.go) before writing a response. A later check can replace an early allowance until the first final write. Use [`peer.ObserveAccess(ctx, callerKind, reason)`](../../internal/platform/peer/server.go) to record the same fields on a unary RPC completion. Both paths use [the shared filter](../../internal/platform/runtime/access.go). Keep authorization independent of the logger. An allowance says only that the access check passed. It cannot confirm a commit or delivery.

Use the registered method and route template or the RPC method to identify the operation. The operator-only `caller_kind` is `user`, `delegated`, `service` or `unknown`. Unrecognized kinds become `unknown`. An unrecognized reason clears both access fields.

| Check | `access_reason` |
| --- | --- |
| Caller and delegation | `missing_caller`, `caller_kind_denied`, `peer_denied`, `delegation_denied` |
| Permission | `action_denied`, `resource_denied`, `replay_denied` |
| Required source of permissions | `source_unavailable`, `source_timeout` |
| Successful check | `allowed` |

These are selected fields from the [mounted HTTP test](../../internal/platform/web/access_test.go). Both refusals give the client the same public problem.

```jsonl
{"content":"http request","method":"POST","route":"/items/:id","status":403,"code":"forbidden","caller_kind":"user","access_reason":"action_denied"}
{"content":"http request","method":"POST","route":"/items/:id","status":403,"code":"forbidden","caller_kind":"user","access_reason":"replay_denied"}
```
