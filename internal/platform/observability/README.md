# Instrumentation

[Catalog](../README.md) · [Monitoring and recovery](../../../docs/operations/README.md)

Keep the [installed foundation](../../../docs/decisions/foundation.md#signals-and-recovery) unsampled and exporter-free. In the [optional profile](../../../docs/decisions/006-observability.md), use a single OTLP/HTTP path for application metrics and traces. Choose local OTLP logs or production stdout collection. Disable competing instrumentation and listeners. Verify the [source filters](../../../docs/technology.md#owners-and-operations) on unmatched paths as well as successful requests.

Log fixed events with bounded fields. Exclude request bodies, authorization headers, raw keys, SQL values, job payloads and unfiltered dependency errors. Propagate approved trace context across calls and messages. Give each delivery attempt its own span. Keep per-request identifiers out of metric labels.

The platform supplies transport, pool, queue and runtime signals. Service owners define business outcomes and objectives. Test a linked request and message path, exporter outage, shutdown flush, duplicate instrumentation and absence of synthetic sensitive markers.
