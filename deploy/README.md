# Environments

[Developer workflow](../docs/development/README.md) · [Operations](../docs/operations/README.md) · [Security](../SECURITY.md)

Compose is the local reference environment. A product can deploy its images on a VPS, Kubernetes or managed infrastructure. Keep the choice of production provider outside the core modules.

| Proposed profile | Starts or provisions |
| --- | --- |
| `minimal` | The selected stateless process without infrastructure. |
| `database` | PostgreSQL, per-service databases, separate migration and application roles. |
| `cache` | Standalone Valkey with an isolated namespace and local limits. |
| `messaging` | NATS JetStream with persistent stream storage, subjects and consumers. |
| `observability` | Loopback-only Collector, Prometheus, VictoriaLogs, Tempo and Grafana. Direct local OTLP logs avoid Docker socket access. |
| `identity` (deferred) | A local OIDC provider and synthetic clients once a concrete issuer example is needed. |
| `full` | The complete reference system and the dependencies its examples select. |

Resolve transitive dependencies from service profiles. A mixed API may need a peer, its database and a relay. Start shared resources once and wait for actual readiness. Keep application readiness distinct from dependency provisioning.

Plan separate locations for Compose definitions, PostgreSQL bootstrap, stream configuration, Valkey settings and monitoring assets. Bind development ports to loopback. Keep interactive volumes persistent and disposable verification stacks isolated by project, network, ports and volumes. Cleanup must target only the resources created by that run.

A production environment supplies trusted identities, verified TLS, secrets, access controls, retention limits, backups, restore procedures, capacity and alert routing. See the [production reference](../docs/technology.md#observability). The demo profile cannot satisfy those requirements.
