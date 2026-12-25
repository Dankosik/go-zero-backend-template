# Instrumentation

[Catalog](../../internal/platform/README.md) · [Monitoring and recovery](../operations/README.md)

Keep the [installed foundation](../decisions/foundation.md#signals-and-recovery) unsampled and exporter-free. In the [optional profile](../decisions/006-observability.md), use one OTLP/HTTP path (metrics/traces), local OTLP logs or stdout collection, no competing instrumentation/listeners, and verified [source filters](../technology.md#owners-and-operations) on matched and unmatched paths. Emit bounded fixed events; exclude bodies, auth headers, raw keys, SQL values, job payloads, and unfiltered dependency errors. Propagate trace context, span each delivery attempt separately, and omit per-request IDs from metric labels. Platform owns transport/pool/queue/runtime signals; services own business SLOs. Test linked request+message traces, exporter outage, shutdown flush, duplicate instrumentation, and zero synthetic secret markers.

## Access outcomes

Call [`web.ObserveAccess(w, callerKind, reason)`](../../internal/platform/web/server.go) with [`local.CallerKind`/`local.AccessReason`](../../internal/platform/runtime/access.go) pre-response (later checks overwrite earlier allowances until final write), or [`peer.ObserveAccess(ctx, callerKind, reason)`](../../internal/platform/peer/server.go) on unary RPC; both share the [access filter](../../internal/platform/runtime/access.go). Keep auth independent of logging (`allowed` never proves commit/delivery). Identify operations by route template + method or RPC method. Operator-only `caller_kind`: `user`, `delegated`, `service`, `unknown` (unknown kind → `unknown`; unknown reason clears both).

| Check | `access_reason` |
| --- | --- |
| Caller & delegation | `missing_caller`, `caller_kind_denied`, `peer_denied`, `delegation_denied` |
| Permission | `action_denied`, `resource_denied`, `replay_denied` |
| Permission source | `source_unavailable`, `source_timeout` |
| Success | `allowed` |

From [mounted HTTP test](../../internal/platform/web/access_test.go) (identical public problem for both refusals):

```jsonl
{"content":"http request","method":"POST","route":"/items/:id","status":403,"code":"forbidden","caller_kind":"user","access_reason":"action_denied"}
{"content":"http request","method":"POST","route":"/items/:id","status":403,"code":"forbidden","caller_kind":"user","access_reason":"replay_denied"}
```

## Operation correlation, RPC, jobs and opt-in export

| Surface | Wiring & emitted signals |
| --- | --- |
| Operations | [`idempotency.Scope.Ref()`](../../internal/platform/idempotency/receipt.go) → [`local.WithOperationRef`](../../internal/platform/runtime/operation.go); emit [`local.OperationOutcome`](../../internal/platform/runtime/operation.go) via [`web.ObserveOperation`](../../internal/platform/web/server.go) / [`peer.ObserveOperation`](../../internal/platform/peer/server.go): `local.OutcomeCreated`, `OutcomeReplayed`, `OutcomeReplayedRace`, `OutcomeMismatch`, `OutcomeDenied`, `OutcomeUnknown`, `OutcomeInProgress`, `OutcomeAborted`, or `svc.OperationOutcome(err)`. |
| Degraded HTTP | Declare lowercase snake-case reasons via [`web.MustDegradedReason`](../../internal/platform/web/server.go) / [`web.ParseDegradedReason`](../../internal/platform/web/server.go); record with [`web.ObserveDegraded`](../../internal/platform/web/server.go) (e.g., `catalog_missing` in [Calculations](../../examples/rpc/calculations/cmd/calculations/main.go)). |
| PostgreSQL | Observe `acquire`, `write`, `before_commit`, `commit`, `rollback` via `postgres.Observer` / `postgres.Observe` (`postgres.Observation`) separating pool wait, SQL, and `COMMIT`; gauges via [`postgres.ObservePool`](../../internal/platform/postgres/diagnostics.go). |
| RPC | Name peers with [`rpcclient.ConnectLocal`](../../internal/platform/peer/rpcclient/client.go), `ConnectTLS`, `ConnectWorkerTLS`. Interceptors forward only `traceparent` (never `baggage`/`net.peer.ip`), log `rpc`/`rpc client` (`peer`, `rpc_method`, `grpc_code`, `outcome`), and emit bounded OTel metrics (`idempotency_outcomes_total` on `peer.ObserveOperation`). |
| River jobs | [`enqueue.NewInserter`](../../internal/platform/jobs/enqueue/client.go) writes `traceparent` + `op_ref` into `river_job.metadata` (`json.RawMessage`, preserving foreign 64-bit ints/payloads). [`jobs.Run`](../../internal/platform/jobs/client.go) builds all attempt contexts: extracts `op_ref`, child-spans immediate first attempts, links retries/delayed runs, classifies PG errors, and logs `job_id`, `max_attempts`, `exhausted`, `op_ref` on `river attempt`. |
| OTLP export | [`telemetry.Start`](../../internal/platform/telemetry/telemetry.go) at startup + bounded `Shutdown` (e.g., `500 ms`) on drain. Off until `Telemetry.Enabled: true`, TLS 1.3 `Endpoint`, explicit `CAFile`, `SampleRatio`. |

```jsonl
{"content":"http request","method":"POST","route":"/v1/invitations","status":500,"code":"outcome_unknown","caller_kind":"user","access_reason":"allowed","op_ref":"0123456789abcdef","op_outcome":"unknown"}
{"content":"http request","method":"POST","route":"/v1/invitations","status":201,"caller_kind":"user","access_reason":"allowed","op_ref":"0123456789abcdef","op_outcome":"replayed"}
{"content":"rpc client","peer":"catalog","rpc_method":"/catalog.v1.CatalogService/GetOffer","grpc_code":"DeadlineExceeded","outcome":"timeout"}
{"content":"river attempt","job_id":42,"queue":"mail","kind":"mail_send_v1","attempt":1,"max_attempts":10,"exhausted":false,"outcome":"success","op_ref":"0123456789abcdef"}
{"content":"river attempt","job_id":43,"queue":"mail","kind":"mail_send_v1","attempt":2,"max_attempts":10,"exhausted":false,"outcome":"cancelled","reason":"mail_conflict"}
```
