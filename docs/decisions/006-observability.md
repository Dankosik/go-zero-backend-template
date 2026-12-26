# ADR 006 — Safe-by-default signals and optional OTLP export

## Decision

Emit health probes, source-redacted structured logs, and unsampled trace correlation by default with zero external observability servers required; make external OTLP export strictly opt-in and non-blocking.

* **Observability never decides business outcomes:** Telemetry initialization failures on enabled configs fail fast at startup, but runtime collector outages or export slowdowns drop telemetry batches rather than blocking requests, commits, or shutdown.
* **Standard instrumentation per signal:** Use Go standard structured logging with a thin source-side redacting and trace-correlating handler, official OpenTelemetry HTTP and gRPC instrumentation exporting over OTLP/HTTP with verified TLS, and non-stop-the-world Go runtime metrics collected from the standard runtime metrics interface with bounded histogram buckets. Do not maintain hand-rolled transport instrumentation or competing scrape listeners; emit targeted failure counters (such as auth trust-source outages, database commit outcomes, idempotency outcomes, and job attempt outcomes) and Go runtime health signals automatically inside the owning platform bricks rather than via manual hooks scattered through business handlers. Emit one redacted structured startup log recording the active Go runtime envelope (parallelism, GC target, and whether a soft memory limit is configured) on long-running processes so misconfigured containers remain visible even without an external collector.
* **Source-side redaction and bounded cardinality:** Redact sensitive keys and secret-bearing values at the source while preserving product domain log fields (never drop unknown business fields through a rigid global allowlist). Bound metric labels with OpenTelemetry metric views to standard semantic conventions and bounded templates (service, route pattern, RPC method, queue, kind, bounded error/outcome codes); never put entity IDs, keys, raw URL paths or queries, client IPs, tokens, or raw error strings into metric labels, span attributes, or access logs.
* **Trace context and async links:** Propagate W3C `traceparent` only (strip untrusted baggage and external state). Link the first delivery attempt across request → commit → enqueue → relay → broker → inbox; start new root spans with span links for retries, delayed executions, fan-in, and operator redrives.
* **Explicit assembly and bounded shutdown:** Keep telemetry selection explicit per process, keep one-shot migration commands isolated from long-running server lifecycles (reserving stdout for structured reports and stderr for redacted diagnostics), and flush metrics and traces concurrently under one bounded shutdown deadline.

## Trade-offs and reversal triggers

* Bounded shutdown can drop trailing telemetry; operators must always verify durable business outcomes from authoritative stores rather than metrics or logs alone.
* Adopting standard OpenTelemetry semantic conventions prioritizes out-of-the-box dashboard and library compatibility over bespoke metric naming.
* Infrastructure owners operate collectors, storage, alert routing, and dashboards; backend artifacts remain portable OTLP/Prometheus/Grafana definitions.
* Revisit reference backends (Prometheus, VictoriaLogs, Tempo, Grafana, Alertmanager) when measured series cardinality, retention, object-store requirements, or AGPL licensing constraints justify VictoriaMetrics, Loki, Jaeger, or non-AGPL dashboards.

[Technology stack](../technology.md) · [Operations](../operations/README.md)
