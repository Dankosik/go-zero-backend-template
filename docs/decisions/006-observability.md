# ADR 006 — Safe-by-default signals and optional OTLP export

## Decision

Emit health probes, allowlisted structured logs, and unsampled trace correlation by default with zero external observability servers required; make external OTLP export strictly opt-in and non-blocking.

* **Observability never decides business outcomes:** Telemetry initialization failures on enabled configs fail fast at startup, but runtime collector outages or export slowdowns drop telemetry batches rather than blocking requests, commits, or shutdown.
* **Single pipeline per signal:** Use one direct OpenTelemetry SDK pipeline (OTLP/HTTP over verified TLS for metrics and traces; allowlisted structured stdout logs collected externally in production, or local OTLP during development). Disable framework request-dumping, default route tracers, and competing `/metrics` scrape listeners so every signal has one sanitized source.
* **Source-side redaction and bounded cardinality:** Filter logs and classify persisted job/database errors at the source—collector redaction cannot undo stdout or database leaks. Bound metric labels to stable templates (service, route template, RPC method, queue, kind, bounded outcome/reason); never put entity IDs, keys, raw paths, client IPs, tokens, or raw error strings into metric labels or span attributes.
* **Trace context and async links:** Propagate W3C `traceparent` only (strip untrusted baggage and external state). Link the first delivery attempt across request → commit → enqueue → relay → broker → inbox; start new root spans with span links for retries, delayed executions, fan-in, and operator redrives.
* **Explicit assembly and bounded shutdown:** Keep telemetry selection explicit per process, keep one-shot recovery and migration commands isolated from long-running server signal handlers (reserving stdout for structured reports and stderr for redacted diagnostics), and flush metrics and traces concurrently under one bounded shutdown deadline.

## Trade-offs and reversal triggers

* Bounded shutdown can drop trailing telemetry; operators must always verify durable business outcomes from authoritative stores rather than metrics or logs alone.
* Infrastructure owners operate collectors, storage, alert routing, and dashboards; backend artifacts remain portable OTLP/Prometheus/Grafana definitions.
* Revisit reference backends (Prometheus, VictoriaLogs, Tempo, Grafana, Alertmanager) when measured series cardinality, retention, object-store requirements, or AGPL licensing constraints justify VictoriaMetrics, Loki, Jaeger, or non-AGPL dashboards.

[Technology stack](../technology.md) · [Operations](../operations/README.md)
