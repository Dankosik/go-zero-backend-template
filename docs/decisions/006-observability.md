# ADR 006 — Optional signal collection and operator profiles

**Status — accepted direction, 16 December 2026.** Platform maintainers own emission and reference dashboards. Operators own access, availability, retention and delivery of alerts.

## Decision

The [Messaging signal contract](../architecture/messaging/operations.md#minimum-signals-and-data-protection) includes capacity sample age, open recovery ranges, the oldest unresolved work and interrupted redrive attempts. Group observations by controlled outcomes. A signal outage cannot decide a business transaction. Keep diagnostic export disabled until the complete marker, outage and navigation checks pass.

Keep health and sanitized structured stdout in the minimal path. For opt-in export use one OTel SDK pipeline and no duplicate application scrape. Collect OTLP/HTTP metrics and traces. Choose one log input per deployment. Locally send logs via OTLP. In production tail sanitized stdout. Use Collector, Prometheus, VictoriaLogs, Tempo and Grafana for local investigation and the production reference. Prometheus evaluates rules and Alertmanager routes production alerts.

The [signal map and comparison](../technology.md#observability) record the exact modes and assumptions. The platform replaces go-zero's HTTP and RPC tracing and Prometheus middlewares with direct OpenTelemetry spans and metrics in [web](../../internal/platform/web/server.go), [peer](../../internal/platform/peer/trace.go), [postgres](../../internal/platform/postgres/diagnostics.go) and [jobs](../../internal/platform/jobs/client.go), restricts propagation to W3C `traceparent` without `baggage`, and filters stdout logs through an allowlisting [logx writer](../../internal/platform/runtime/log.go). Opt-in TLS 1.3 OTLP/HTTP export lives in [telemetry](../../internal/platform/telemetry/telemetry.go) and remains disabled by default; [marker and outage tests](../../internal/platform/telemetry/telemetry_test.go) and the [real-database collector outage check](../../tests/adoption/invitations_faults_test.go) verify 404, 405, panic, database error, active blocked export during writes and bounded shutdown before a product enables export.

The [River middleware](../../internal/platform/jobs/README.md#detect-and-repair-stalled-work) selects a bounded failure reason before River persists the error. Log filtering alone cannot protect the database. The relay uses the same reason in its existing attempt log. Enqueue metadata propagation preserves caller-owned JSON values verbatim via `json.RawMessage` and reads `op_ref` through the `go-zero`-free [correlation package](../../internal/platform/runtime/correlation/correlation.go).

One-shot recovery commands reserve stdout for a successful report. Route logx to stderr before loading configuration. The normal server configuration path initializes go-zero process signal handlers through `conf` and `local`; [event](../../internal/platform/event/trace.go) and [jobs/enqueue](../../internal/platform/jobs/enqueue/client.go) therefore avoid importing `internal/platform/runtime` so one-shot recovery commands never link `go-zero/core/proc`. These commands use a single strict YAML document with explicit field names and accept existing JSON files. They handle TERM and interrupt through the context used by the database and broker. Check persisted state after a lost response. Process termination cannot prove rollback.

## Alternatives and consequences

The opt-in local stack accepts additional processes and a Grafana plugin for the same investigation workflow as production. A single Collector file exporter suffices for CI signal checks. Prefer Loki for object-store log retention. Revisit VictoriaMetrics and vmalert under measured load, and Alloy for an existing discovery fleet. When AGPL components are excluded, qualify alternative visualization and tracing and check the full license inventory.

Before release demonstrate trace-to-log navigation both ways, one ingest path, alert delivery, retention and redaction during exporter outage and recovery. No dashboard availability is required to process a request.
