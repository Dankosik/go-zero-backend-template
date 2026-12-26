# Technology stack

[Building a service](building-a-service.md) · [Product vision](vision.md) · [Architecture](architecture/README.md) · [Decisions](decisions/README.md)

This register records the high-level technology choices behind the platform, why each fits, and when to reconsider it. Active dependency versions, tool pins, and security advisories live in the repository manifests and automated vulnerability checks—never duplicate them here.

Prefer self-hostable open source, Go stdlib primitives, and open protocols; managed services and thin official SDK adapters fit whenever they preserve the required failure and operational semantics.

## Stack summary

| Area | Selection | Why it fits | Reconsider when |
| --- | --- | --- | --- |
| Service foundation | Go stdlib (HTTP, structured logging, signal contexts, strict JSON), YAML v3, `grpc-go` ([ADR 001](decisions/001-stdlib-foundation.md)) | Standard Go interfaces with zero umbrella-framework overrides, packaged into deep fail-closed platform bricks for consistent serving, config, and shutdown. | A specialized protocol requirement (such as bidirectional streaming gateways or WebSockets) outgrows standard HTTP/gRPC primitives. |
| Contracts & generation | OpenAPI (`oapi-codegen` server bindings, optional `openapi-typescript` and `openapi-fetch` client), Protobuf (`buf`, `protoc-gen-go`, `protoc-gen-go-grpc`) ([ADR 004](decisions/004-contracts.md)) | One HTTP contract for Go routing and typed Fetch requests. Applications retain control of strict decoding, pre-parse auth and recovery. | Cross-language runtime validation or GraphQL/streaming APIs justify dedicated tooling. |
| Relational storage | PostgreSQL + native `pgx` + handwritten SQL + Goose ([ADR 011](decisions/011-postgres.md)) | Native transactions shared directly across business writes, idempotency receipts, inbox ledgers, and job enqueues; explicit SQL constraints and append-only migrations. | Repetitive CRUD mapping justifies `sqlc` (still tx-bound) or fleet-wide schema drift justifies a planner. |
| Optional cache | Valkey + direct `go-redis` ([ADR 008](decisions/008-cache.md)) | BSD-licensed key-value store with narrow `GET`/`SET`/`DEL` surface and explicit TLS/retry controls lacking in framework wrappers. | Measured pipelining/client-side tracking justifies another client, or operator-supplied Redis requires separate license/compatibility review. |
| Local durable jobs & outbox | River OSS on PostgreSQL ([ADR 005](decisions/005-delivery-profile.md)) | Atomic transactional enqueue on the same database transaction as business state; eliminates broker dependency for local work and avoids a hand-rolled queue/poller. | Dedicated archival, strict per-entity sequencing, narrower DB grants, or multi-transport routing outweighs shared schema maintenance. |
| Cross-service messaging | NATS JetStream ([ADR 005](decisions/005-delivery-profile.md)) | Lightweight self-hostable broker with file-backed limit streams, explicit consumer ACKs, and deduplication windows for independent subscribers. | Log-scale partitioned replay or existing streaming infrastructure points to Kafka + CDC, AMQP requirements point to RabbitMQ, or long-running orchestrated workflows point to Temporal. |
| Identity & trust | Standard OIDC Discovery & multi-algorithm asymmetric verification (`coreos/go-oidc`, `go-jose`), RFC 9068 Bearer, lean in-process browser BFF (AEAD PKCE cookies, PostgreSQL session handles without stored OAuth tokens, Fetch Metadata/Origin cross-origin protection), RFC 8693 token exchange, workload mTLS | Provider-neutral standards-based separation between browser sessions, API access tokens, user delegation, and service-to-service identity; works with any OIDC provider (self-hosted or managed) while keeping active browser sessions resilient to IdP outages and fail-closed on verification. | Opaque API tokens, browser-initiated downstream OAuth token relaying, or an existing SPIFFE/service-mesh identity plane changes the trust boundary. |
| External SaaS adapters | Thin adapters over official SDKs or standard protocols (transactional email via official API SDK or mandatory-TLS SMTP, payment gateway inquiry patterns) | Keeps provider calls isolated behind narrow boundaries without maintaining hand-rolled HTTP/protocol engines. | Provider failure semantics or volume require a dedicated brokered integration service. |
| Observability | Standard structured logging + OpenTelemetry (`otelhttp`, `otelgrpc`, OTLP/HTTP) → Collector → Prometheus, VictoriaLogs, Tempo, Grafana, Alertmanager ([ADR 006](decisions/006-observability.md)) | Vendor-neutral standard instrumentation with safe defaults (outer probes + source-redacted stdout logs without external servers), bounded-cardinality views, and pluggable operator backends. | Retention/cardinality points to VictoriaMetrics/`vmalert`, object-store log retention points to Loki, or AGPL restrictions require non-AGPL visualization and tracing stores. |
| Backups & delivery | `pgBackRest` (PostgreSQL PITR), JetStream DR snapshots, single multi-stage container build ([ADR 010](decisions/010-build.md)) | Encrypted off-host recovery and immutable non-root images with externalized config and secrets; no mandatory cloud or orchestrator. | Platform-managed storage/brokers provide equivalent isolated restore verification. |

## Delivery and observability trade-offs

* **No dual-write shortcuts:** Direct broker publish outside a database transaction loses events or emits phantom work on crash; in-process queues lose work on restart. Durable obligations commit atomically in PostgreSQL first.
* **No bespoke telemetry lock-in:** Use standard OpenTelemetry HTTP and gRPC instrumentation with bounded-cardinality views and source-redacted structured logging so raw paths, secrets, and unbounded labels never leave the process while product domain log fields remain intact.
* **No implicit shared cache or circuit breakers:** Optional caches stay outside authorization and write correctness; route-wide breakers must not block local idempotent replays during a downstream outage.

## Licensing posture

nilshift uses the [MIT license](../LICENSE). Products must also account for the licenses of every Go module, database, broker, and observability tool they ship or operate.

* **MPL-2.0 (River OSS):** Distributing binaries linked with covered modules requires preserving notices and providing access to covered source and modifications.
* **AGPLv3 / source-available options (e.g. Grafana, Loki, Tempo, Redis):** Operators must evaluate self-hosted deployment and compliance obligations before adopting them; Apache-2.0 or BSD alternatives exist where AGPL is restricted.
* **Audit per product release:** Inventory transitive Go modules, container base layers, and operated infrastructure whenever releasing a product.
