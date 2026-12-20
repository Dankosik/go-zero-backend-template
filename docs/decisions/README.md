# Architecture decision records

[Overview](../../README.md) · [Roadmap](../roadmap.md) · [Technology decision register](../technology.md)

An accepted direction records what the project intends to build. It says nothing about runtime readiness. A provisional choice has a named verification step before release. Preserve earlier records when a decision changes and link the replacement.

The [local runtime decisions](foundation.md) and [verification record](../../tests/foundation.md) document the implemented go-zero subset and its limits.

| Record | Status | Decision |
| --- | --- | --- |
| [001](001-go-zero.md) | Accepted direction | Use go-zero and goctl as the service foundation. |
| [002](002-delivery.md) | Superseded by 005 | Provisional delivery selection and alternatives. |
| [003](003-distribution.md) | Accepted direction | Keep one runtime module, isolate the tool graph and separate product generation from the reference shop. |
| [004](004-contracts.md) | Accepted direction | Derive OpenAPI, use Protobuf for RPC and events, verify access tokens separately from login. |
| [005](005-delivery-profile.md) | Accepted direction | Use PostgreSQL, River, JetStream and a transactional Inbox with explicit recovery limits. |
| [006](006-observability.md) | Accepted direction | Use optional OTLP export, Prometheus, VictoriaLogs, Tempo, Grafana and Alertmanager. |
| [007](007-release.md) | Accepted direction | Promote independent digests and support adjacent releases with longer retained-data obligations. |
| [008](008-cache.md) | Accepted direction | Use Valkey and direct go-redis for the optional cache. |
| [009](009-repository.md) | Accepted | Reconcile Go commands, test isolated service images and transfer the verified digest. |
| [010](010-build.md) | Accepted | Delegate image batches to Buildx Bake and keep distribution tooling in the template. |
| [011](011-postgres.md) | Accepted for local data | Separate schema releases from request processes and keep grants, transactions and recovery with the service owner. |

[Prior experiment notes](evidence.md) explain the trade-offs behind these choices. They are historical observations from another checkout and isolated fixtures.

Keep the decision, alternatives, consequences, evidence, owner and reversal condition together. A future record should supersede an earlier one explicitly when the assumptions change.
