# Technology decision register

[Overview](../README.md) · [Decision history](decisions/README.md) · [Implementation gates](roadmap.md) · [Failure matrix](../tests/README.md)

Technology selections, candidate pins/EOLs, advisories, license/scale triggers, upstream evidence, OpenAPI rules, P0–P2 coverage, and probes. Scope/handoff: [vision](vision.md), [roadmap](roadmap.md#current-state), [ADR 003](decisions/003-distribution.md), [ADR 007](decisions/007-release.md). Confirm active pins in manifests and behavior in code. Prefer self-hostable open source and standard protocols; managed services fit when they meet required behavior.

| Scope | Include | Leave out |
| --- | --- | --- |
| Application | Go APIs, selected packages, config, health, diagnostics, tests | Unused infra, sample identities, template dep |
| Capabilities | [Platform source](../internal/platform/README.md), grants, migrations, checks | RPC server for clients, broker for local jobs/API |
| Reference | [Minimal synthetic examples](../examples/README.md) for tests | Full shop, sample credentials, shared domain |
| Operator | Trust, DNS, access, budgets, registry, backups, signals, paging | Mandatory cloud, cluster, mesh, hosted control plane |

**Navigate** — [Foundation](#foundation) · [Contracts and trust](#contracts-and-trust) · [Data and cache](#data-and-cache) · [Jobs and delivery](#jobs-and-delivery) · [Observability](#observability) · [Build and operations](#build-and-operations) · [Decision coverage](#decision-coverage) · [Evidence and remaining decisions](#evidence-and-remaining-decisions)

## Foundation

Apply [ADR 001](decisions/001-go-zero.md) and [ADR 003](decisions/003-distribution.md); split services only for distinct business or operational responsibility.

### Versions and maintenance

[Installed pins](../dev/README.md) and manifests govern active behavior; verify `go list -m all` and upstream maintenance before release.

| Owner | Selection & manifest | Maintenance & triggers |
| --- | --- | --- |
| Runtime | [Go 1.27.5](https://go.dev/doc/devel/release), [go-zero 1.11.0](https://github.com/zeromicro/go-zero/releases/tag/v1.11.0), [goctl 1.11.0](https://github.com/zeromicro/go-zero/releases/tag/tools/goctl/v1.11.0); root `go.mod`/`go.sum`. | Go supports 2 major lines; patch promptly, qualify next minor before EOL, review framework/generator tags separately. |
| Runtime graph | `x/net 0.65.0`, OTel API/SDK & OTLP trace exporters `1.48.0`, `grpc-go 1.86.0`, `protobuf-go 1.36.12`, Prometheus `client_golang 1.25.0` (exporters off by default). | Upstream [go-zero 1.11.0 `go.mod`](https://github.com/zeromicro/go-zero/blob/v1.11.0/go.mod) hits vulnerable paths ([probe](#disposable-probes): [GO-2026-7051](https://pkg.go.dev/vuln/GO-2026-7051), [GO-2026-6975](https://pkg.go.dev/vuln/GO-2026-6975), [GO-2026-6974](https://pkg.go.dev/vuln/GO-2026-6974)). Retest profiles after MVS changes. |
| Repository | [mise](https://mise.jdx.dev/dev-tools/mise-lock.html) `2026.12.9` (`2026.12.8` tested), [Just](https://just.systems/man/en/) `1.59`, `just tools` + local Buf plugins; `goctl`, plugins, `govulncheck` in [dev/tools/go.mod](../dev/tools/go.mod). | One runtime module; verify 4 `tool` targets. Plain `go build`/`go test` needs no installer; CI sets `GOWORK=off`, `GOTOOLCHAIN=local`. |
| Delivery | Pinned image digests & action revisions; record platform digest + compiler, generator, plugin, scanner versions. | [Renovate 45.38.0](https://docs.renovatebot.com/modules/manager/) for supported managers (audit custom pins, group coupled updates; Dependabot if simpler). |

* **Overrides:** Keep `x/net 0.65.0` and OTel overrides in runtime and `goctl` builds; track [GO-2026-7052](https://pkg.go.dev/vuln/GO-2026-7052). `golang.org/x/crypto` resolved to `0.61.0` (past [GO-2026-5932](https://pkg.go.dev/vuln/GO-2026-5932)); pick `0.62.0+` when used, check reachability, avoid unused direct deps.
* **Advisory gate:** Audit [Go vuln DB](https://go.dev/doc/security/vuln/), upstream feeds ([Grafana](https://grafana.com/security/security-advisories/)), and images on change/promotion. Block affected releases until patched or an owner logs exposure, mitigation, and expiry; update manifests first, regenerate, test consumers, retain prior digest until rollback passes (register edits never patch adopters).

### Contract generation

Use `goctl`, Buf, and `protoc` for derived bindings/contracts; keep config, adapters, migrations, tests, and domain logic product-owned. Test pinned generators on real inputs ([`goctl` can format inputs and save backups](https://github.com/zeromicro/go-zero/blob/3628771af6315d71f2a3bd5ec27698b4b0926ec4/tools/goctl/api/gogen/gen.go#L103-L148)); see [dev/README.md](../dev/README.md) and [direct adoption](development/README.md#use-a-pattern-in-a-product).

### Process and traffic policy

| Need | Selection | Risk & reversal |
| --- | --- | --- |
| Startup | go-zero `conf`, YAML, env overrides, typed `ServiceContext`; validate budgets/creds pre-listen; reverse-unwind failures. | One owner per process/pool; no Viper, reflection DI, or live reload until rotation demands hot swap. |
| Discovery | Long-lived [gRPC client](../internal/platform/peer/rpcclient/client.go) per peer (IP/DNS), default `pick_first`. | Per-instance balancing only when callers see backends; test stale addresses/reconnect. |
| [Timeout budget](patterns/research/timeout-budget.md) | Parent context + per-op caps; child deadline `min(peer cap, parent - commit/response reserve)`; skip zero-budget calls; 1 app attempt. | Framework timeouts omit commit reserve; propagate cancel. [Bounded jittered retries](patterns/research/retry-with-backoff.md#who-can-authorize-another-attempt) only for safe reads/idempotent work at one layer (count transport retries). |
| Admission | Sync process-wide go-zero `syncx` limits, no local breaker; bound queues, isolate slow work. | Qualify CPU shedding & per-dependency breakers first; keep route breakers off mixed replay/write paths; check overload logs; edge quotas across replicas (no implicit Redis). |
| Lifecycle | [go-zero `core/proc`](https://github.com/zeromicro/go-zero/tree/v1.11.0/core/proc) + ordered shutdown; separate `/livez`, `/readyz` (survives optional peer loss), worker progress. | Single-server HTTP ([`web/serve.go`](../internal/platform/web/serve.go)) & RPC ([`peer/server.go`](../internal/platform/peer/server.go)) drain: [Foundation shutdown](decisions/foundation.md#signals-and-recovery). Test partial startup/expiry. |

In multi-service processes, evaluate `service.WithStarter` and `proc.AddWrapUpListener` for early readiness withdrawal; never rely on parallel `ServiceGroup` stops for dependency order, retain 1.11.0 wrap-up, join owners before cleanup, and test early signals under `-race`.

## Contracts and trust

[ADR 004](decisions/004-contracts.md): one writer per artifact; diff against merge base and supported releases (schema diffs miss auth, latency, semantics).

| Boundary | Selection | Trade-off & check |
| --- | --- | --- |
| REST | `.api` → `goctl` → `goctl api swagger` → [kin-openapi 0.154.0](https://github.com/getkin/kin-openapi/blob/v0.154.0/openapi2conv/openapi2_conv.go) (OpenAPI 3.0.3) + error/security overlays; [oasdiff 1.45](https://github.com/oasdiff/oasdiff). | [Extra responses can lack schemas](https://github.com/zeromicro/go-zero/blob/3628771af6315d71f2a3bd5ec27698b4b0926ec4/tools/goctl/api/swagger/response.go); reject missing/conflicting ops, test examples on mounted server, no second router/editable spec; drop converter once native output passes. |
| Input | Stock go-zero for tolerant routes; [`encoding/json/v2`](https://pkg.go.dev/encoding/json/v2) (`RejectUnknownMembers`, `http.MaxBytesReader`) + [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457.html) for [strict writes](contracts/foundation.md). | [HTTP comparison](#http-and-replay) exposed permissive parsing. Authorize before body read and replay; reject duplicate/unknown keys, bad UTF-8, wrong case, trailing docs, ambiguous zero/absent. |
| RPC | Protobuf `proto3` (`optional` scalars), unary gRPC; [Buf 1.76](https://buf.build/docs/breaking/rules/) lint + `FILE` breaking; `protoc-gen-go 1.36.12` & `protoc-gen-go-grpc 1.6.2` via Buf; [goctl RPC](https://go-zero.dev/reference/cli-guide/rpc/) + `protoc 37.0` for staging scaffolds only. | Preinstall tools to avoid [implicit setup](https://github.com/zeromicro/go-zero/blob/3628771af6315d71f2a3bd5ec27698b4b0926ec4/tools/goctl/rpc/generator/generator.go); drop duplicate bindings, verify imports, call stub over `grpc.ClientConn`; reserve removed tags/names, test both directions. Streaming/Protovalidate only for real streams or cross-language constraints. |
| Events | Producer-owned binary Protobuf ([event contracts](architecture/messaging/contracts.md)), CloudEvents NATS headers, same Buf toolchain, versioned subjects, raw bytes for redrive. | Offline typed decode avoids JSON evolution path; revisit structured mode for external consumers or schema registry for independent publishers; test retained bytes/unknown versions. |
| Edge | Call Orders directly; add go-zero REST edge only when composition earns it (bounded parallel reads, required/optional responses, identity forwarding, one budget). | [Native gRPC gateway](https://go-zero.dev/guides/gateway/grpc/) fits transcoding, not partial success, price validity, or compensation. Operators own ingress, WAF, browser policy. |

* **OpenAPI reproducibility:** Require title/version in metadata, strip volatile `x-date` from intermediate Swagger, emit deterministic JSON, compare renders, fail on missing title/body schema/op.
* **Bearer identity ([`identity/README.md`](../internal/platform/identity/README.md)):** Explicit anonymous routes; protected profiles fail closed. Use [RFC 9068](https://www.rfc-editor.org/rfc/rfc9068.html) tokens via [golang-jwt/jwt 5.4.0](https://github.com/golang-jwt/jwt/releases/tag/v5.4.0) + [jwkset 0.11.4](https://github.com/MicahParks/jwkset) behind [`bearer/trust.go`](../internal/platform/identity/bearer/trust.go) (`trust.Ready` lazy JWKS) instead of `keyfunc` or `jwx` (revisit `jwx` for encryption/extra JOSE); reject token-directed key URLs, test rotation/outage via in-process JWKS.
* **Browser OIDC & authz:** Browser backends use [`bearer/oidc.go`](../internal/platform/identity/bearer/oidc.go) + `x/oauth2` (PKCE per [RFC 9700](https://www.rfc-editor.org/rfc/rfc9700.html)), keeping `pgx`/`x/oauth2` out of Bearer APIs and avoiding `go-oidc`/`go-jose`; opaque tokens/immediate revocation need a separate adapter. Avoid go-zero's [JWT failure handler](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/handler/authhandler.go) (dumps requests); check tenant/resource/action in Go per attempt, adding a policy engine only for shared external rules.
* **Workload trust ([`decisions/foundation.md`](decisions/foundation.md#protected-transports)):** Outside tests require verified TLS, short-lived operator identities, mTLS 1.3 + SAN/peer authz ([`rpcclient/client.go`](../internal/platform/peer/rpcclient/client.go), [`peer/server.go`](../internal/platform/peer/server.go)), ingress or [REST cert/key](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/engine.go). Reject spoofable headers, delegate audience-bound context only, scope data creds, rotate secret files via overlapping roots/restart/revoke, keep secrets out of profiles/images/CI. SPIFFE/mesh only with an existing identity plane.

## Data and cache

### PostgreSQL profile

[PostgreSQL 18.7](https://www.postgresql.org/support/versioning/) (18 line EOL Nov 2030); one DB, migrator role, and restricted runtime roles per service (no cross-service SQL/distributed tx; stateless services omit). [ADR 011](decisions/011-postgres.md) splits DB/schema ownership from migrator object ownership. Pools, TLS/SCRAM/grants (`<service>_migrator`/`_app`/`_worker`), and commit/rollback rules: [`internal/platform/postgres/README.md`](../internal/platform/postgres/README.md), [data checks](../tests/data.md).

| Choice | Why it fits | Alternative & reversal |
| --- | --- | --- |
| [pgx 5.13.0](https://github.com/jackc/pgx/security/advisories/GHSA-w9rp-vfrh-q8vv) + [pgxpool](https://pkg.go.dev/github.com/jackc/pgx/v5/pgxpool) | Direct `pgx.Tx` across repos, Inbox, River pgx; native PG codes, cancel, parameterized/bounded queries. | [go-zero `sqlx`](https://github.com/zeromicro/go-zero/blob/v1.11.0/core/stores/sqlx/sqlconn.go) (`database/sql`) pairs with [`riverdatabasesql`](https://pkg.go.dev/github.com/riverqueue/river/riverdriver/riverdatabasesql) (`Session` lacks `pgx`); no dual pools/unwrapping. |
| Handwritten SQL; [sqlc 1.31.1](https://docs.sqlc.dev/en/latest/guides/using-go-and-pgx.html) (`pgx/v5`, tx-bound) when mapping repeats | Explicit constraints, conditional updates, `RETURNING`. | Generated CRUD misses replay winners/stock constraints; GORM adds lifecycle policy (revisit for CRUD-heavy apps; require clean gen & plans). |
| [Goose 3.30.2](https://github.com/pressly/goose/releases/tag/v3.30.2) versioned SQL | Serialized runner, append-only SQL, empty/upgrade tested, no-tx exemptions (concurrent indexes). | [golang-migrate](https://github.com/golang-migrate/migrate) works, but Goose avoids two formats; schema planner only for fleet drift. Run `rivermigrate` before referencing app SQL. |

Lint SQL with [Squawk](https://squawkhq.com/) `2.75`; rehearse lock duration. Before transaction pooling, qualify `pgx` `cache_describe` and River `PollOnly` (or keep a `LISTEN/NOTIFY` session). Default to [Read Committed](https://www.postgresql.org/docs/18/transaction-iso.html) (losing insert reads winner in a **subsequent** statement); use `Serializable` only for proven cross-row anomalies, retrying side-effect-free transactions within budget on serialization/deadlock errors; never open a second pool write inside an active tx.

### Optional cache

Standalone **[Valkey 9.2.2](https://github.com/valkey-io/valkey/releases/tag/9.2.2)** locally ([BSD](https://github.com/valkey-io/valkey/blob/9.2.2/COPYING)), limited to `GET`, `SET` with TTL, `DEL`. Operator-supplied [Redis 8.12.2](https://redis.io/legal/licenses/) is a compatibility target under AGPLv3, RSALv2, or SSPLv1 (reopen for vendor commands, cluster routing, or failover; never infer full parity from probes).

Use native [go-redis 9.24.1](https://github.com/redis/go-redis/blob/v9.24.1/options.go) directly (TLS, ACL, bounds, `ContextTimeoutEnabled`/`MaxRetries`/`DialerRetries`: [`internal/platform/redis/README.md`](../internal/platform/redis/README.md)) with [maintenance notifications](https://github.com/redis/go-redis/blob/v9.24.1/redis.go) set to `maintnotifications.ModeDisabled` (forced fails on Valkey; auto downgrades). Go-zero's [standalone Redis adapter](https://github.com/zeromicro/go-zero/blob/v1.11.0/core/stores/redis/redisclientmanager.go) keys by address, fixes 3 retries, and disables TLS verification (revisit only if scoped creds, verified TLS, safe logs, and retry caps become configurable). Benchmark [Rueidis](https://github.com/redis/rueidis) `1.0.80` or [valkey-go](https://github.com/valkey-io/valkey-go) only for measured pipelining/tracking. Policy: [`patterns/cache-aside.md`](patterns/cache-aside.md); [request coalescing](patterns/research/request-coalescing.md#when-callers-leave) only after measuring repeated expensive work with bounded registration, lifetime, and drain.

## Jobs and delivery

[ADR 005](decisions/005-delivery-profile.md) selects independent-event delivery (finite outage/replay windows, repair staff, no global ordering). Wire schemas, lifecycle, and APIs: [messaging architecture](architecture/messaging/README.md) ([contracts](architecture/messaging/contracts.md), [operations](architecture/messaging/operations.md), [recovery](architecture/messaging/recovery.md)) and [`jobs`](../internal/platform/jobs/README.md), [`outbox`](../internal/platform/outbox/README.md), [`jetstream`](../internal/platform/jetstream/README.md), [`inbox`](../internal/platform/inbox/README.md).

| Need | Selection & owner | Boundary rationale |
| --- | --- | --- |
| Poll / delayed | Context + post-completion timer loop (disposable); [River OSS 0.51.2](https://github.com/riverqueue/river/releases/tag/v0.51.2) + `riverpgxv5` (durable). | No broker for local work; persist due times/unique keys when missed runs matter. |
| Request replay | Shared key handling + service equality/authz/outcomes; atomic principal, op, key, input, snapshot. | HTTP cache cannot separate buyers/changed quotes; reauthorize on hit before Catalog; only winner enqueues. |
| Outbox | River [`InsertTx`](https://riverqueue.com/docs/transactional-enqueueing) in same tx commits immutable bytes, subject, ID on dedicated queue + bounded pool. | Avoids second table; API needs DB only; error/uncertain `PubAck` retries; keep exhausted jobs. |
| Transport | [NATS Server 2.15.4](https://github.com/nats-io/nats-server/releases/tag/v2.15.4), [`nats.go` 1.56 JetStream](https://pkg.go.dev/github.com/nats-io/nats.go/jetstream), `natscli 0.5.2`. | File-backed `Limits` streams, `DiscardNew`, dedup window, expected stream, sync `PubAck`; check [2.15 upgrades](https://docs.nats.io/release-notes/upgrade-to-2.15) & [GHSA-p849-62j6-rhc5](https://github.com/nats-io/nats-server/security/advisories/GHSA-p849-62j6-rhc5). |
| Inbox | Durable pull per logical subscription, explicit ACK, bounded batch/in-flight, tx-bound ledger + mutation + follow-up. | ACK after commit; missed ACK/uncertain commit redelivers while ledger survives; remote payment needs own state machine & reconciliation. |

* **Wire:** Allocate [UUIDv7](https://pkg.go.dev/uuid#NewV7) once; store base64 Protobuf bytes in JSONB and retry exact bytes ([Protobuf is not canonical](https://protobuf.dev/programming-guides/serialization-not-canonical/)). Out-of-order rules/gap parking live in event contracts (use a sequenced relay if gaps cannot be resolved).
* **River:** Override [River 0.51.2 deletion defaults](https://github.com/riverqueue/river/blob/v0.51.2/client.go) (`-1` retention for discarded/cancelled on all leaders; bounded queue ≠ archive). Schema-wide maintenance [can discard unknown kinds](https://github.com/riverqueue/river/blob/v0.51.2/internal/maintenance/job_rescuer.go#L338-L375): deploy decoders to all leaders first, use `LeaderElectionDisabled` only while qualified leaders remain, [upgrade River modules together](https://riverqueue.com/docs/updating-river).
* **JetStream:** 1 replica locally, 3 across failure domains in prod with explicit disk sync ([replication & R3](https://docs.nats.io/learn/clustering/replication-and-r3)); `DiscardNew` does not stop age expiry. [`BackOff` & `MaxDeliver`](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/consumer_config.go) govern timeout redelivery (`BackOff[0]` replaces ACK wait); commit permanent failures to `inbox_quarantine` before `Term`; capture [advisories](https://docs.nats.io/learn/monitoring/advisories-and-events) on `JS_ADVISORIES` and reconcile before expiry (no auto-DLQ). Retain ledger past **all** delayed/replay/restore histories.

### Alternatives under the same failure model

| Option | Buys | Why wait |
| --- | --- | --- |
| Direct / Core NATS | Minimal infra for expendable notices | Post-commit crash loses events; PG job suffices until independent subscribers exist. |
| [Watermill Forwarder](https://watermill.io/advanced/forwarder/) | Portable routing + SQL forwarding | [4.1.5 reader](https://github.com/ThreeDotsLabs/watermill-sql/blob/v4.1.5/pkg/sql/schema_adapter_postgresql.go#L183-L200) blocked on older open tx in probes; River also schedules delayed jobs. Revisit for multi-transport. |
| Dedicated PG relay | Independent archive, disposition, sequencing, retention | Must own leasing, fairness, retry, cleanup, monitoring; adopt when schema-wide River policy or bounded history fails. |
| [Debezium Outbox](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html) + [Kafka](https://kafka.apache.org/42/design/design/) | Partitioned replay + pipeline integration | Adds offsets, keys, sink recovery, [slot WAL controls](https://www.postgresql.org/docs/18/runtime-config-replication.html); prefer for existing ops or log-scale replay. |
| [RabbitMQ quorum queues](https://www.rabbitmq.com/docs/quorum-queues) | Work distribution, routing, DLQ | Prefer for AMQP consumers; retained multi-consumer replay points to RabbitMQ Streams. |
| Redis queue / [Temporal](https://docs.temporal.io/workflow-execution) | Redis jobs or durable orchestrated timers/compensation | Redis needs PG handoff; Temporal adds workflow versioning + service plane; teach choreography first. |

**Licensing:** Template is MIT; [River OSS is MPL 2.0](https://github.com/riverqueue/river/blob/v0.51.2/LICENSE) (preserve notices, [provide covered source/modifications](https://www.mozilla.org/en-US/MPL/2.0/FAQ/) with binaries; no Pro). Inventory transitive licenses/images per release, pin external servers by digest; MIT cannot relicense covered components.

## Observability

[ADR 006](decisions/006-observability.md) selects a shared OTLP profile. Health, allowlisted JSON logs, and unsampled correlation run with zero external servers by default ([foundation](decisions/foundation.md#signals-and-recovery)). Application OTel instrumentation, opt-in TLS 1.3 OTLP/HTTP export ([`telemetry.go`](../internal/platform/telemetry/telemetry.go)), and portable Prometheus/Grafana artifacts ([`diagnostics.md`](operations/diagnostics.md), [`prometheus-rules.yaml`](operations/observability/prometheus-rules.yaml)) are implemented; external collector and storage backends remain optional operator profiles. Collector outages never decide commits.

* **Local:** Collector Contrib `0.167` + stores below on loopback/disk (synthetic data, full sampling, 1d metrics/traces, 3d logs; verify memory limits). Logs via Go OTLP bridge (no stdout tailer/Docker socket); CI can run Collector + bounded file exporter (check markers).
* **Production:** Single region, trusted tenant, modest traffic: persistent block storage (metrics/logs), object storage (Tempo), Alertmanager paging. Host Collector tails stdout; gateway Collector takes OTLP metrics/traces (combine on single host). HA: replicate rules + Alertmanager across domains, dual-send to independent Prometheus replicas, normalize replica labels, rehearse failover. Managed backends swap in without app changes.

```text
Orders REST ──gRPC──► Catalog ──► authoritative lookup
    │
    └── pgx transaction [draft + replay + River job + approved trace parent]
            └── relay attempt ──publish──► JetStream ──delivery──► audit attempt
                              ◄──PubAck──             ◄──ACK after Inbox + effect commit

each process
  OTel metrics ──OTLP/HTTP──► Collector ──► Prometheus ──rules──► Alertmanager ──► pager
  OTel spans ────OTLP/HTTP──► Collector ──► Tempo
  sanitized logs ─► local OTLP OR production stdout + filelog ─► Collector ─► VictoriaLogs
  infrastructure exporters ◄── Collector scrape ──► same metrics pipeline
                                 Grafana queries Prometheus, VictoriaLogs and Tempo
```

### Owners and operations

| Signal | Producer | Store, query & recovery |
| --- | --- | --- |
| Metrics | OTel Go `1.48` `MeterProvider`; bounded views (route, op, status, runtime, pgxpool, cache, queue age, exhaustion, redelivery, Inbox, worker); scrape infra exporters only (PG, Valkey, JetStream). | [Prometheus 3.13.7 LTS](https://prometheus.io/docs/introduction/release-cycle/) (EOL Jul 2027), protected [OTLP receiver](https://prometheus.io/docs/guides/opentelemetry/), cumulative sums, exemplars; `promtool` tests; time/size caps + WAL headroom; no dual app scrape or span-derived counters. |
| Logs | `logx` `SetWriter` → allowlisting JSON `slog` shared with River (service, env, severity, op, outcome, trace/span IDs); prod `filelog` checkpoints. | [VictoriaLogs 1.56](https://docs.victoriametrics.com/victorialogs/data-ingestion/opentelemetry/) (`1.56.0`) via OTLP/HTTP `/insert/opentelemetry/v1/logs`, LogsQL; stream fields: service/env only (IDs as fields); test caps, rotation loss, snapshot restore. |
| Traces | OTel Go provider + batch processor; safe HTTP/gRPC, named `pgx` (no SQL), River, JetStream, Inbox. Collector bounds memory, filters, batches, retries. | [Tempo 3.1.2](https://github.com/grafana/tempo/releases/tag/v3.1.2) single binary, bucket, WAL, block retention, TraceQL + ID lookup; check old-block reads post-upgrade, expect crash/overload gaps. |
| UI & alerts | Grafana OSS `13.4.0`, stable UIDs, [VictoriaLogs plugin 0.36.1](https://github.com/VictoriaMetrics/victorialogs-datasource/releases/tag/v0.36.1); Tempo `tracesToLogsV2` → LogsQL by trace/span ID; [manual derived field](https://docs.victoriametrics.com/victorialogs/integrations/grafana/) → Tempo (auto-links target Jaeger). | [Alertmanager 0.35.1](https://prometheus.io/docs/alerting/latest/alertmanager/) routes Prometheus alerts; persist silences, back up Grafana, rules/dashboards in Git, test firing/resolve without Grafana; no duplicate Grafana rules. |

* **Framework overrides ([`patterns/observability.md`](patterns/observability.md)):** Disable [HTTP request logging](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/handler/loghandler.go#L143-L168), DevServer, [trace agent](https://github.com/zeromicro/go-zero/blob/v1.11.0/core/trace/agent.go), and native REST trace/Prometheus middleware—[go-zero's HTTP histogram](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/handler/prometheushandler.go) caps at `1000 ms`, built-in OTLP/gRPC uses insecure transport, and [404 tracing](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/engine.go#L244-L267) bypasses route switches. Replace `logx` via [`SetWriter`](https://github.com/zeromicro/go-zero/blob/v1.11.0/core/logx/logs.go) (collector redaction cannot undo stdout leaks); keep RPC spans in [`rpcclient/trace.go`](../internal/platform/peer/rpcclient/trace.go) and [`peer/trace.go`](../internal/platform/peer/trace.go); no `/metrics` listener.
* **Hooks, links & profiling:** Use [`postgres.Observe`](../internal/platform/postgres/diagnostics.go) and [`postgres.ObservePool`](../internal/platform/postgres/diagnostics.go) for sanitized database metrics and unregistrable pool stats (unlike `otelpgx.RecordStats`, which lacks an unregister handle and conflicts with [ADR 006](decisions/006-observability.md)); keep `redisotel` statement capture off. First Outbox attempt links enqueue → publish → delivery → Inbox as parent/child; retries/redrive/fan-in/delayed jobs start new roots with [span links](https://opentelemetry.io/docs/specs/semconv/messaging/messaging-spans/) via [`jobs`](../internal/platform/jobs/client.go) and [`jobs/enqueue`](../internal/platform/jobs/enqueue/client.go) (rather than `otelriver`, which always calls `span.RecordError` on raw worker errors and propagates `tracestate` across attempts). Head-sample trusted roots (tail sampling only with trace-aware routing, bounded memory, defined wait—delayed jobs outlive it). Keep [`pprof`](https://pkg.go.dev/net/http/pprof) and [`FlightRecorder`](https://pkg.go.dev/runtime/trace#FlightRecorder) private/time-limited; defer continuous profiling until repeated incidents justify it.

### Alternatives by role

| Role | Evidence & maturity | Decision boundary |
| --- | --- | --- |
| Prometheus vs [VictoriaMetrics 1.158](https://docs.victoriametrics.com/victoriametrics/changelog/) | Single-node VM takes [OTLP](https://docs.victoriametrics.com/victoriametrics/integrations/opentelemetry/); [MetricsQL](https://docs.victoriametrics.com/victoriametrics/metricsql/) differs on `rate`/`increase`. | Prometheus bundles rules, native semantics, LTS; switch when retention/ingest justifies `vmalert` + query migration. No dual-scrape. |
| [Mimir 3.2](https://grafana.com/docs/mimir/latest/get-started/about-grafana-mimir-architecture/) | Remote storage, multitenancy, ruler; preferred ingest adds Kafka (classic distinct). | Multi-tenant platform on object storage with ops team; keep one rule owner. |
| [Loki 3.7.11](https://grafana.com/docs/loki/latest/send-data/otel/) vs [VictoriaLogs 1.56](https://docs.victoriametrics.com/victorialogs/changelog/) | Loki: LogQL/object store ([Simple scalable deprecated](https://grafana.com/docs/loki/latest/get-started/deployment-modes/)). VictoriaLogs 1.x: single-node disk. | VictoriaLogs for uniform layout, OTLP, Apache 2.0 (plugin + manual links); Loki for object-store retention or LogQL (test [compactor retention](https://grafana.com/docs/loki/latest/operations/storage/retention/) + rebuild dashboards). |
| Tempo vs [Jaeger 2.23](https://www.jaegertracing.io/docs/2.23/storage/badger/) | Jaeger bundles OTLP/UI/Badger ([Grafana links](https://grafana.com/docs/grafana/latest/datasources/jaeger/)); larger installs need storage plan. | Tempo for TraceQL + object storage; [Tempo 3.1.2 arch](https://github.com/grafana/tempo/blob/v3.1.2/docs/sources/tempo/introduction/architecture.md) exempts monolithic from Kafka, while [deploy overview](https://grafana.com/docs/tempo/latest/set-up-for-tracing/setup-tempo/deploy/) requires Kafka-compatible infra for distributed mode—reassess there. |
| [VictoriaTraces 0.13](https://docs.victoriametrics.com/victoriatraces/changelog/) | Self-contained storage, [OTLP](https://docs.victoriametrics.com/victoriatraces/data-ingestion/), LogsQL, Jaeger API; [Tempo compat & service graphs](https://docs.victoriametrics.com/victoriatraces/querying/) experimental. | Evaluate with VictoriaLogs + Jaeger source to drop object storage; prove lookup, links, upgrades, restore under load (VM maturity ≠ trace readiness). |
| [Collector](https://opentelemetry.io/docs/collector/components/receiver/) vs [Alloy 1.23](https://grafana.com/docs/alloy/latest/reference/components/loki/loki.source.docker/) | OTLP stable, `filelog` beta (test rotation); Alloy adds Docker discovery + Loki/Prom. | Collector for portable OTLP + one host agent; Alloy for secured discovery fleets (no privileged Docker socket). Cap [retry queues](https://opentelemetry.io/docs/collector/resiliency/), meter drops, block duplicate readers. |
| Victoria agents | [vmagent](https://docs.victoriametrics.com/victoriametrics/vmagent/), [vlagent](https://docs.victoriametrics.com/victorialogs/vlagent/), [vtagent](https://docs.victoriametrics.com/victoriatraces/vtagent/) (`0.13` → OTLP/HTTP protobuf). | Per-signal replication/buffering; omit locally; check discovery, protocol, overflow before replacing Collector with three agents. |
| Eval & UI | [vmalert](https://docs.victoriametrics.com/victoriametrics/vmalert/) runs remote rules + [LogsQL stats](https://docs.victoriametrics.com/victorialogs/vmalert/) to Alertmanager; [Grafana Alerting](https://grafana.com/docs/grafana/latest/alerting/) combines sources. | Metrics paging independent of UI; move rules only for cross-source/log-only alerts; Grafana fits either store, Alertmanager either evaluator. |

* **Licenses:** AGPLv3: [Grafana/Loki/Tempo](https://grafana.com/licensing/), [Mimir](https://github.com/grafana/mimir). Apache 2.0: [Prometheus](https://github.com/prometheus/prometheus), [Alertmanager](https://github.com/prometheus/alertmanager), [Collector](https://github.com/open-telemetry/opentelemetry-collector), [Alloy](https://github.com/grafana/alloy), [Jaeger](https://github.com/jaegertracing/jaeger), [VictoriaMetrics](https://github.com/VictoriaMetrics/VictoriaMetrics), [VictoriaLogs](https://github.com/VictoriaMetrics/VictoriaLogs), [VictoriaTraces](https://github.com/VictoriaMetrics/VictoriaTraces). Audit binaries, plugins, enterprise add-ons, and build tools (incl. Renovate) separately.
* **Scale & license triggers:** `>1M` active series or `>30 days` retention prompt (not Prometheus limits) benchmarking VictoriaMetrics `1.158.0` + `vmalert` (test counter-reset, dashboards, alerts, exemplars). If AGPL is banned, qualify Perses + Jaeger over a supported store and rebuild drilldowns. ClickHouse stacks (e.g. SigNoz) fit analytics teams but add a DB.
* **Cost test:** Cap time/bytes before ingest (metrics ≥1 rollout; logs/traces through investigation delay within privacy bounds). Measure at equal load/retention: active series, buckets, streams, bytes/day, RSS/CPU, disk/object ops, query latency, drops, restore time; test restarts/upgrades/history. Bounded template labels only (no order/buyer/event/raw URL/error labels); no pre-measured cost winner.

### Operator walkthrough

SQL, metric maps, and runbooks: [`operations/diagnostics.md`](operations/diagnostics.md).

1. **Backlog:** Worker collector per DB emits oldest unresolved publication age (incl. discarded jobs, from original creation—never latest retry—zeroed only on empty read), queue counts, last poll. Alert on `max by (service, queue) (outbox_oldest_unresolved_seconds)` vs SLO, exhaustion, stale collection, disk/retention headroom; correlate PubAck errors, heartbeats, pool waits, lag (low count hides an old stuck job).
2. **Delayed order:** Authorized lookup of saved trace ref (Orders → Catalog → commit → queue → relay → broker → audit/Inventory); fall back to persisted timestamps if spans are missing; search logs by trace ID, widen retry windows, follow redrive links, check Inbox before reissuing (draft never reserves stock).
3. **Cache vs rejection:** Correlate cache timeout/fallback saturation with pool pressure and peer latency; price conflicts and out-of-stock decisions increment separate bounded business outcomes after authoritative reads (never retry as infra errors). Prove by pausing cache and exhausting inventory independently.

## Build and operations

[ADR 007](decisions/007-release.md), [ADR 009](decisions/009-repository.md), [ADR 010](decisions/010-build.md), [dev tools](../dev/README.md), [workflows](../.github/workflows/README.md), [Dockerfile](../build/Dockerfile) define checks and handoff (ordinary Go checks need no container daemon).

* Test failure boundaries with disposable deps and real processes: hold writers via SQL locks, withhold commit replies via test proxy (TCP cut alone cannot prove commit timing), inspect fresh-connection state, pair refusals with success controls.
* Verify the [selected image](operations/release.md) per platform (identity, config, health, signals, limits; native libs need ABI tests). Distribution owner owns SBOM, scanning, signing, digest delivery, notices/source access, scanner freshness/exceptions, destination digest checks.

### Deployment and recovery

* Products own release units (config, migrations, protocol versions, shutdown); infrastructure owner controls placement, rollout, recovery. Scope version overlap/retained readers to real consumers/work (no starter upgrade window).
* **Expand-contract:** Expand schema → deploy compatible readers/repair workers → deploy writers; gate on error rate, readiness, queue age, migration state. Roll back prior digest/config only if it reads current data/work (else pause writers, forward-fix); contract after rollback/backlog windows close.
* **Backup & restore:** [pgBackRest 2.60.1](https://pgbackrest.org/user-guide.html) + `natscli 0.5.2` for encrypted [PG base backups + WAL/PITR](https://www.postgresql.org/docs/18/continuous-archiving.html), role/config backups, [JetStream DR](https://docs.nats.io/learn/backup-recovery/disaster-recovery). Rehearse isolated off-host restores (single service from shared cluster = isolated timeline PITR + validated extraction); restore business rows, replay, Inbox, River together; reprovision grants/consumers; never assume a globally consistent cut. Fence writers/effects/redrive until reconciled, rebuild caches, measure RPO/RTO. Independent-history reconciliation: [`operations/restore.md`](operations/restore.md#compare-evidence-and-repair).

## Decision coverage

[Roadmap](roadmap.md#delivery-order) orders delivery; every capability ships with diagnostics and [failure checks](../tests/README.md).

| [Catalog](patterns/README.md) group | Delivery now | Trigger to change |
| --- | --- | --- |
| P0 tx | Shared Outbox, Inbox, idempotency; minimal business fixture. | Share mechanics inside product; keep domain rules local. |
| P0 runtime | Configured retries, breakers, DLQ; shared budgets, ordered drain, cache policy, quarantine coordination. | Adapters only for observed gaps (cancelled waiters, expired advisory pointers). |
| P1 concurrency | [Optimistic revisions](patterns/research/optimistic-locking.md), conditional stock updates, [keyset pagination](patterns/research/cursor-pagination.md#what-the-boundary-means) (sort key + ID), [bounded queues](patterns/research/bulkhead.md#where-to-reserve-capacity); measure repetition before shared fills. | Unique constraints over distributed locks; [resource-enforced fencing](patterns/research/distributed-lock.md#three-different-promises) for cross-system leases. |
| P1 Saga | [Worked choreography](patterns/research/saga-choreography.md#where-the-shop-directs-recovery): Inventory reserves once, Payments uses stable key + reconciliation, Orders compensates declines, Notifications persists one delayed job. | Durable orchestrator only for cross-step timers/restartable coordination; log duplicate risk where senders cannot reconcile. |
| P2 reads | Owned tables, audit projection, bounded replay; no general CQRS, event sourcing, or CDC. | Read models for query pressure, event sourcing for schema-evolving history, CDC for operated log integration. |
| P2 rollout | Single trust domain, scoped keys, immutable config, staged rollout. | Prove tenant isolation across pools, jobs, events, cache; flags only for independent cohorts with safe defaults, owner, removal date. |

## Evidence and remaining decisions

* **External evidence:** [2026 Stack Overflow DB survey](https://survey.stackoverflow.co/2026/technology/data/databases) (PostgreSQL familiarity); [CNCF Tech Radar](https://www.cncf.io/wp-content/uploads/2026/11/CNCF-Tech-Radar-survey-W5-261020-3.pdf) and [OTel interop survey](https://opentelemetry.io/blog/2026/otel-prometheus-interoperability/) (Prometheus/OTel adoption, multiple paths—no throughput/staffing prediction); [Zerodha](https://www.cncf.io/case-studies/zerodha/) and [NATS graduation](https://www.cncf.io/announcements/2026/11/10/cncf-announces-nats-graduation-solidifying-a-production-ready-foundation-for-messaging-across-cloud-and-edge/) (maturity—does not validate this JetStream topology).
* **Contested choices:** PG queues vs CDC, Valkey vs Redis, monitoring stores; River's [author report](https://brandur.org/river) carries adoption interest and River is pre-1.0 (chosen for tx/recovery fit); VictoriaTraces is emerging. Maintainer judgment, not benchmarks or star counts.
* **Prior work:** Reviewed [`go-backend-template@062751a`](https://github.com/Dankosik/go-backend-template/tree/062751a95e456bb9162ee07db9517a3b5539201c) read-only: reused [lookup-before-peer](https://github.com/Dankosik/go-backend-template/blob/062751a95e456bb9162ee07db9517a3b5539201c/services/orders/internal/orders/create.go), [overlapping writer/snapshot assertions](https://github.com/Dankosik/go-backend-template/blob/062751a95e456bb9162ee07db9517a3b5539201c/tests/smoke/drafts_test.go), local Buf plugins; moved enqueue into the winning tx (confirmation callbacks leave a crash window).

### Disposable probes

Non-CI checks in isolated temp modules/containers (fixtures/logs external). Recreate in [tests](../tests/README.md) against generated code, middleware, images, and roles before claiming support; never promote probe versions directly to pins.

#### HTTP and replay

Pre-repo comparison against [`go-backend-template@826bc0f` (`062751a`)](https://github.com/Dankosik/go-backend-template/tree/062751a95e456bb9162ee07db9517a3b5539201c) on Go `1.27.5` (10 Quotes transport checks):

* **Parsing:** Original `10/10`; Huma `2.41.0` `8` statuses / `2` complete; go-zero `1.11.0` `4` statuses / `0` complete; tailored fixtures `10/10` (no Orders proof). Exact media-type check rejected successful responses with `charset`; [go-zero's parser](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/httpx/requests.go) accepted duplicate keys, unknown fields, and trailing JSON → motivates strict writes.
* **Breaker & logs:** After synthetic failures, [default middleware](https://github.com/zeromicro/go-zero/blob/v1.11.0/rest/engine.go) admitted `2/32` follow-ups vs `32/32` with breaker off (probabilistic, no DB) → keep local replay reachable during peer outages. Default failure logs leaked synthetic markers → verify redaction through mounted middleware.

#### December 16 probes

`darwin/arm64` Go `1.27.5` (plus pre-repo Docker delivery/cache runs):

| Experiment | Observation | Boundary / next check |
| --- | --- | --- |
| `goctl 1.11.0`: edit logic, regen, build, GET (admin/telemetry off) | Logic checksum unchanged, Swagger 2.0, HTTP 200 `null`, zero infra; symlinked temp path failed, physical path worked. | Real op, pristine regen, conflict safety on Linux/macOS. |
| Swagger twice + `kin-openapi 0.154.0` | Missing title, volatile `x-date` differed; title + stripping `x-date` gave byte-identical OpenAPI 3.0.3 JSON. | Single GET only; test auth writes, required fields, problem schemas. |
| `govulncheck 1.11.0` before/after [overrides](#versions-and-maintenance) | `8` findings (`GO-2026-7051`, `GO-2026-6974/6975`) → `0`, build/GET passed. Historical compile mixed REST, `zrpc` (historical), `pgx`, River, `nats.go`, `go-redis`, `jwx`, `jwkfetch` (omitted then-planned `jwt/v5` + `keyfunc`, replaced by `jwt/v5` + `jwkset` + `bearer/trust.go`). | Point-in-time scan misses optional integrations, tools, images. |
| Mounted go-zero (breaker/req-log off), PG `18.7`, `503` peer | `64` failures, then `32` saved `201` replies, `64` peer calls. | Auth Orders, gRPC peer, dependency breaker, contention, overload, restart. |
| PG `18.7`, `pgx 5.13.0`, River `0.51.2`, NATS `2.15.4`, `nats.go 1.56` | Rollback left `0` drafts/jobs; repeat win `1` each; `SIGKILL` post-`PubAck` left running job; `1 s` timeout / `2 s` rescue finished attempt 2, `1` msg in `90 s` dedup window (earlier tx ID open). | Real roles, multi-leader, capacity rejection, longer outage, broker failover (timings ≠ prod defaults). |
| Receipt rollback, redelivery w/o ACK, commit + ACK; Watermill | `1` ledger row, `1` effect. [Watermill `1.5.3` + SQL `4.1.5` + NATS `2.2.0`](https://github.com/ThreeDotsLabs/watermill-sql/blob/v4.1.5/pkg/sql/schema_adapter_postgresql.go) (pre-repo probe on NATS `2.15.3`) rolled back with write and applied once past `2 s` dedup window, but blocked on older open tx ID while River finished (ordering trade-off, not throughput). | Simulated ACK drop on single DB/broker; kill real consumer, separate DB, quarantine retention, reconciliation. |
| OTel `1.48` `traceparent` → River → relay → NATS; 404 | `3` deliveries matched trace ID; synthetic baggage absent. Go-zero 404 (tracing/logging off + SDK recorder) emitted `1` span with raw path + query marker. | `traceparent` only (no privacy proof); test all sinks, 404, overload, errors, retries, links, outage, shutdown at full sampling. |
| Valkey `9.2.2`, `go-redis 9.24.1`, `Rueidis 1.0.80` (plus Redis `8.12.2`) | Both distinguished miss/hit, failed reads during `400 ms` pause (`60 ms` ctx, `350 ms` guard), recovered on resume. | Standalone plaintext; test TLS failure, pool exhaustion, fallback amplification, stale repopulation, go-zero Redis adapter retry/TLS. |

### Evidence from the parallel review

Second review on separate fixtures (checked against fixture sources, outside test suite):

* Standalone `SIGTERM` drained work; strict decoder passed `10` cases; route breaker dropped `30/32` synthetic replays; custom unmatched-route hook stopped the 404 span (repeat on generated server before export).
* Historical HTTP → `zrpc` tracing fixture (in-memory River, optional JetStream) and `otelriver` fixture (linked worker root) do not prove sampled checkout across real jobs, collector, storage, and Grafana.
* Standalone Redis adapter accepted untrusted TLS and leaked a synthetic value in slow log; comparison forced maintenance negotiation on Valkey and used `MaxRetries=0` (default retries) in some runs—test disabled retries, TLS rejection, and telemetry together.
* Separate PG runs verified app-role enqueue without `DELETE`, `DELETE` denial, and changed-payload detection—repeat with release migrations, worker grants, multiple leaders, and independently restored consumer.

Justifies explicit controls; does not prove production latency, memory ratios, cross-store durability, or end-to-end privacy.

### Decisions for adopters

| Owner | Consequence & smallest useful verification |
| --- | --- |
| Product | Ordering, freshness, retry horizon, deletion, audit. Strict sequencing or indefinite reconstruction reopens ADR 005; delay a predecessor past window and repair. |
| Security | Issuer, token profile, trust roots, revocation bound, tenant model. Keep routes closed until rotation, unauthorized replay, and wrong-peer tests pass. Template has [private reporting](../SECURITY.md#reporting); adopters name their own owner. |
| Operator | Availability, RPO/RTO, outage budget, storage cost, paging. Size retention, rescue, and capacity together; restore with pending jobs, page on stalled relay, measure recovery time; pick managed/redundant signals if monitoring downtime is unacceptable. |
| Release | Registry, signing trust, provider, architecture list. Verify and roll back one digest on target before any production claim. |
