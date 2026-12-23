# Instrumentation

[Catalog](../../internal/platform/README.md) · [Monitoring and recovery](../operations/README.md)

Keep the [installed foundation](../decisions/foundation.md#signals-and-recovery) unsampled and exporter-free. In the [optional profile](../decisions/006-observability.md), use a single OTLP/HTTP path for application metrics and traces. Choose local OTLP logs or production stdout collection. Disable competing instrumentation and listeners. Verify the [source filters](../technology.md#owners-and-operations) on unmatched paths as well as successful requests.

Log fixed events with bounded fields. Exclude request bodies, authorization headers, raw keys, SQL values, job payloads and unfiltered dependency errors. Propagate approved trace context across calls and messages. Give each delivery attempt its own span. Keep per-request identifiers out of metric labels.

The platform supplies transport, pool, queue and runtime signals. Service owners define business outcomes and objectives. Test a linked request and message path, exporter outage, shutdown flush, duplicate instrumentation and absence of synthetic sensitive markers.

## Access outcomes

Call [`web.ObserveAccess(w, callerKind, reason)`](../../internal/platform/web/server.go) with typed [`local.CallerKind` and `local.AccessReason`](../../internal/platform/runtime/access.go) constants before writing a response. A later check can replace an early allowance until the first final write. Use [`peer.ObserveAccess(ctx, callerKind, reason)`](../../internal/platform/peer/server.go) to record the same fields on a unary RPC completion. Both paths use [the shared filter](../../internal/platform/runtime/access.go). Keep authorization independent of the logger. An allowance says only that the access check passed. It cannot confirm a commit or delivery.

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

## Operation correlation, RPC, jobs and opt-in export

Compute a safe operation reference with [`idempotency.Scope.Ref()`](../../internal/platform/idempotency/receipt.go), attach it to context via [`local.WithOperationRef`](../../internal/platform/runtime/operation.go) and record the final [`local.OperationOutcome`](../../internal/platform/runtime/operation.go) via [`web.ObserveOperation`](../../internal/platform/web/server.go) on HTTP or [`peer.ObserveOperation`](../../internal/platform/peer/server.go) on unary RPC (`local.OutcomeCreated`, `local.OutcomeReplayed`, `local.OutcomeReplayedRace`, `local.OutcomeMismatch`, `local.OutcomeDenied`, `local.OutcomeUnknown`, `local.OutcomeInProgress`, `local.OutcomeAborted`, or `svc.OperationOutcome(err)` on failures). Partial degraded HTTP replies declare bounded lowercase snake-case reasons in their owning package with [`web.MustDegradedReason`](../../internal/platform/web/server.go) or [`web.ParseDegradedReason`](../../internal/platform/web/server.go) and record them via [`web.ObserveDegraded`](../../internal/platform/web/server.go) (for example `catalog_missing` in [Calculations](../../examples/rpc/calculations/cmd/calculations/main.go)). PostgreSQL writers observe `acquire` (on slow wait or refusal), `write`, `before_commit`, `commit` and `rollback` through `postgres.Observer` or `postgres.Observe` with `postgres.Observation` so slow SQL writes stay distinguishable from pool wait and `COMMIT` latency.

Name outbound RPC dependencies with [`rpcclient.ConnectLocal`](../../internal/platform/peer/rpcclient/client.go), `rpcclient.ConnectTLS` or `rpcclient.ConnectWorkerTLS`. The `peer` and `rpcclient` interceptors propagate only `traceparent` (never `baggage` or `net.peer.ip`), emit `rpc` server logs and `rpc client` logs (`peer`, `rpc_method`, `grpc_code`, `outcome`) and record bounded OTel metrics (including `idempotency_outcomes_total` when `peer.ObserveOperation` is called). Transactional River inserts through [`enqueue.NewInserter`](../../internal/platform/jobs/enqueue/client.go) add `traceparent` and `op_ref` to `river_job.metadata` using `json.RawMessage` so foreign caller values (such as 64-bit integers or nested payloads) remain untouched; [`jobs.Run`](../../internal/platform/jobs/client.go) is the single place that forms the River attempt context (extracting `op_ref`, starting a child span on immediate first attempts or linking retries/delayed jobs, classifying PostgreSQL failures into bounded reasons and logging `job_id`, `max_attempts`, `exhausted` and `op_ref` on `river attempt`), so specialized workers with their own configuration and shutdown budgets inherit correlation automatically.

Call [`telemetry.Start`](../../internal/platform/telemetry/telemetry.go) once at process startup and `Shutdown` with a bounded timeout (for example 500 ms) during drain, plus [`postgres.ObservePool`](../../internal/platform/postgres/diagnostics.go) for pool state gauges. Export stays off until `Telemetry.Enabled: true` is configured with a TLS 1.3 `Endpoint`, explicit `CAFile` and `SampleRatio`.

```jsonl
{"content":"http request","method":"POST","route":"/v1/invitations","status":500,"code":"outcome_unknown","caller_kind":"user","access_reason":"allowed","op_ref":"0123456789abcdef","op_outcome":"unknown"}
{"content":"http request","method":"POST","route":"/v1/invitations","status":201,"caller_kind":"user","access_reason":"allowed","op_ref":"0123456789abcdef","op_outcome":"replayed"}
{"content":"rpc client","peer":"catalog","rpc_method":"/catalog.v1.CatalogService/GetOffer","grpc_code":"DeadlineExceeded","outcome":"timeout"}
{"content":"river attempt","job_id":42,"queue":"mail","kind":"mail_send_v1","attempt":1,"max_attempts":10,"exhausted":false,"outcome":"success","op_ref":"0123456789abcdef"}
{"content":"river attempt","job_id":43,"queue":"mail","kind":"mail_send_v1","attempt":2,"max_attempts":10,"exhausted":false,"outcome":"cancelled","reason":"mail_conflict"}
```
