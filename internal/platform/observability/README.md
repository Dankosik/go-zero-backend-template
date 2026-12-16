# Instrumentation

[Catalog](../README.md) · [Monitoring and recovery](../../../docs/operations/README.md)

Use go-zero logging and tracing extension points. Select a single owner for each HTTP, RPC and database signal. Export through a configured OpenTelemetry pipeline. Keep telemetry optional for local startup.

Log fixed events with bounded fields. Exclude request bodies, authorization headers, raw keys, SQL values, job payloads and unfiltered dependency errors. Propagate approved trace context across calls and messages. Give each delivery attempt its own span. Keep per-request identifiers out of metric labels.

The platform supplies transport, pool, queue and runtime signals. Service owners define business outcomes and objectives. Test a linked request and message path, exporter outage, shutdown flush, duplicate instrumentation and absence of synthetic sensitive markers.
