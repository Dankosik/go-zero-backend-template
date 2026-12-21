# Capability catalog

[Architecture](../../docs/architecture/README.md) · [Pattern priorities](../../docs/patterns/README.md) · [Command inventory](../../dev/README.md)

A capability is a selectable unit of behavior. It may be a framework configuration, a small Go package or a worked example. These names describe planned responsibilities. They do not imply that a package already exists or that each row needs a separate library.

| Capability | Delivers | The service decides |
| --- | --- | --- |
| [Service runtime](../../docs/decisions/foundation.md) | [Typed settings](local/), [endpoint checks](endpoint/), [HTTP admission and TLS](web/) and optional [unary RPC](peer/) | Exposure, caller verification, allowed peers, minimum ready operation and resource lifetimes |
| [Service clients](../../tests/adoption/testdata/messaging/clients/README.md) | [Named unary connections, caller reserve](peer/client.go) and [workload trust](peer/tls.go) | Expected peer names, response validation, required answers, readiness and connection teardown |
| [postgres](postgres/README.md) | Verified pgx pool, [bounded acquisition](postgres/README.md#use-an-application-login), rollback, commit classification and migration conventions | Schema, queries, time budgets, lock policy and atomic boundary |
| [redis](redis/README.md) | go-redis client, local Valkey, connection limits, key isolation and diagnostics | Whether to use the store and which operations tolerate retries |
| [cache](cache/README.md) | Cache-aside, sample-age checks, expiry and bounded fallback | Freshness, keys, invalidation and authoritative reads |
| [jetstream](jetstream/README.md) | NATS connections, stored publication, durable subscriptions and recovery signals | Subjects, consumers, ordering requirements and retention objectives |
| [event](event/README.md) | Binary CloudEvents mapping, retained header evidence and attempt correlation | Typed payload, producer and subject ownership, schema and revision semantics |
| [outbox](outbox/README.md) | Durable publication intent in a PostgreSQL transaction, relay and redrive | Which state transition creates an event and its immutable contents |
| [inbox](inbox/README.md) | Deduplication of local effects, commit and acknowledgement sequence | Consumer identity and the mutation to apply |
| [idempotency](idempotency/README.md) | Replay records, conflict handling and uncertain outcome recovery | Key scope, semantic equality, lifetime and terminal outcomes |
| [jobs](jobs/README.md) | River job execution, delayed work, retries and recovery | Work type, deadlines, external effects and safe repetition |
| [identity](identity/README.md) | Verified principals and service identity | Authorization for the requested resource and action |
| [observability](observability/README.md) | Trace propagation, approved fields and common dashboards | Business events, service objectives and business metrics |
| [testkit](testkit/README.md) | Reusable contract checks and disposable resource setup | Business assertions and expected failure side effects |

## Composition rules

Start with [one operation](../../docs/development/README.md#take-the-http-operation). Import the packages it uses and supply the matching settings in the application. The command that owns a database pool calls the [PostgreSQL constructor](postgres/pool.go). The [inventory check](../../dev/repo/data.go) compares each command's transitive imports with its mounted configuration. A transitive Go module dependency alone selects no resources.

* A stateless HTTP service can run with only its framework and configuration. An RPC client does not imply a local RPC server.
* Cache-aside selects the `redis` client capability. The client alone implies no cache policy. An optional cache must not become a required write dependency.
* Durable jobs select PostgreSQL and River. A periodic poll can use a simple bounded loop.
* The reference Outbox selects PostgreSQL, River and a relay with JetStream access. The API process can commit intent while the broker is offline.
* The reference Inbox selects a durable JetStream subscription and the consuming service's PostgreSQL database. Select Outbox as well only for durable follow-up events.
* A process gets one pool per database, one lifecycle owner for each connection and one telemetry pipeline. A module requesting an existing resource reuses it.

Every module definition should document its selected dependencies, generated files, required settings, owned data, health policy, shutdown sequence, failure tests and removal path. A change to a default must explain how deployed projects receive it.
