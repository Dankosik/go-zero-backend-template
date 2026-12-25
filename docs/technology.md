# Technology stack

[Product vision](vision.md) · [Architecture](architecture/README.md) · [Decisions](decisions/README.md)

This register records the high-level technology choices behind the template, why each fits, and when to reconsider it. Active dependency versions, tool pins, and security advisories live in the repository manifests and automated vulnerability checks—never duplicate them here.

Prefer self-hostable open source and open protocols; managed services fit whenever they preserve the required failure and operational semantics.

## Stack summary

| Area | Selection | Why it fits | Reconsider when |
| --- | --- | --- | --- |
| Service framework | Go + go-zero ([ADR 001](decisions/001-go-zero.md)) | Structured HTTP/RPC conventions, typed config, and lifecycle hooks without forcing wrappers over native libraries. | Maintaining framework overrides costs more than the boilerplate it saves. |
| Contracts & generation | go-zero `.api` (`goctl`), Protobuf (`buf`, `protoc`) ([ADR 004](decisions/004-contracts.md)) | Contract-first wire definitions with reproducible generated bindings; OpenAPI conversion and schema compatibility checks remain standard tooling. | Cross-language validation rules or streaming APIs require dedicated tooling. |
| Relational storage | PostgreSQL + native `pgx` + handwritten SQL + Goose ([ADR 011](decisions/011-postgres.md)) | Native transactions shared directly across business writes, idempotency receipts, inbox ledgers, and job enqueues; explicit SQL constraints and append-only migrations. | Repetitive CRUD mapping justifies `sqlc` (still tx-bound) or fleet-wide schema drift justifies a planner. |
| Optional cache | Valkey + direct `go-redis` ([ADR 008](decisions/008-cache.md)) | BSD-licensed key-value store with narrow `GET`/`SET`/`DEL` surface and explicit TLS/retry controls lacking in framework wrappers. | Measured pipelining/client-side tracking justifies another client, or operator-supplied Redis requires separate license/compatibility review. |
| Local durable jobs & outbox | River OSS on PostgreSQL ([ADR 005](decisions/005-delivery-profile.md)) | Atomic transactional enqueue on the same database transaction as business state; eliminates broker dependency for local work and avoids a hand-rolled queue/poller. | Dedicated archival, strict per-entity sequencing, narrower DB grants, or multi-transport routing outweighs shared schema maintenance. |
| Cross-service messaging | NATS JetStream ([ADR 005](decisions/005-delivery-profile.md)) | Lightweight self-hostable broker with file-backed limit streams, explicit consumer ACKs, and deduplication windows for independent subscribers. | Log-scale partitioned replay or existing streaming infrastructure points to Kafka + CDC, AMQP requirements point to RabbitMQ, or long-running orchestrated workflows point to Temporal. |
| Identity & trust | OIDC/OAuth2 Bearer (RFC 9068), browser OIDC with PKCE, RFC 8693 token exchange, workload mTLS | Standards-based separation between browser sessions, API access tokens, user delegation, and service-to-service identity with fail-closed verification. | Opaque tokens, immediate centralized revocation, or an existing SPIFFE/service-mesh identity plane changes the trust boundary. |
| Observability | OpenTelemetry (OTLP/HTTP) → Collector → Prometheus, VictoriaLogs, Tempo, Grafana, Alertmanager ([ADR 006](decisions/006-observability.md)) | Vendor-neutral instrumentation with safe defaults (probes + allowlisted stdout logs without external servers) and pluggable operator backends. | Retention/cardinality points to VictoriaMetrics/`vmalert`, object-store log retention points to Loki, or AGPL restrictions require non-AGPL visualization and tracing stores. |
| Backups & delivery | `pgBackRest` (PostgreSQL PITR), JetStream DR snapshots, single multi-stage container build ([ADR 010](decisions/010-build.md)) | Encrypted off-host recovery and immutable non-root images with externalized config and secrets; no mandatory cloud or orchestrator. | Platform-managed storage/brokers provide equivalent isolated restore verification. |

## Delivery and observability trade-offs

* **No dual-write shortcuts:** Direct broker publish outside a database transaction loses events or emits phantom work on crash; in-process queues lose work on restart. Durable obligations commit atomically in PostgreSQL first.
* **No framework telemetry lock-in:** Replace framework request logging, tracing, and scrape middlewares with direct OpenTelemetry and allowlisted structured logging so raw paths, secrets, and unbounded labels never leave the process.
* **No implicit shared cache or circuit breakers:** Optional caches stay outside authorization and write correctness; route-wide breakers must not block local idempotent replays during a downstream outage.

## Licensing posture

The template itself is MIT-licensed, but adopting products inherit the licenses of every Go module, database, broker, and observability tool they ship or operate:

* **MPL-2.0 (River OSS):** Distributing binaries linked with covered modules requires preserving notices and providing access to covered source and modifications.
* **AGPLv3 / source-available options (e.g. Grafana, Loki, Tempo, Redis):** Operators must evaluate self-hosted deployment and compliance obligations before adopting them; Apache-2.0 or BSD alternatives exist where AGPL is restricted.
* **Audit per product release:** Inventory transitive Go modules, container base layers, and operated infrastructure whenever releasing a product.
