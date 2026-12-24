# Capability catalog

[Action and test index](../../README.md#create-a-product) · [Copy guide](../../docs/development/README.md) · [Architecture](../../docs/architecture/README.md)

Treat this directory as a modular Go library. [Take it whole or select packages](../../docs/development/README.md#use-a-pattern-in-a-product) with their dependencies and portable tests. Share the product's copy across callers. The table describes what each component supplies and which decisions stay with the application.

Each command opens and closes the resources it uses. For example, an API can record a publication through [outbox/record](outbox/record/) while a separate worker uses [outbox/relay](outbox/relay/) to contact the broker. Both packages can live in the same product without the API importing the relay.

| Reuse | The package supplies | The product decides |
| --- | --- | --- |
| [runtime](runtime/) (Go package `local`), [endpoint](endpoint/) and [web](web/) | Typed configuration, address validation, allowlisting logs, `op_ref` correlation, HTTP admission, TLS and shutdown | Listener exposure, startup budget, operations and readiness |
| [telemetry](telemetry/) | Opt-in TLS 1.3 OTLP/HTTP trace and metric export with bounded non-blocking flush and redacted errors | Enabling export, collector endpoint, trust root and sampling ratio |
| [recovery](recovery/) | Configuration and cancellation for one-shot commands | Who may run a repair and how to verify the result |
| [peer](peer/) | Unary connections, deadline reserve and workload trust | Allowed peers, required answers, response checks and lifecycle |
| [Bearer](identity/bearer/) and [browser](identity/browser/) | Token verification, RFC 8693 exchange and optional OIDC sessions | Enrollment, account mapping, resource permissions and revocation |
| [delegation](delegation/README.md) | RFC 8693 caller exchange and mTLS peer-to-client gRPC guard | Target audiences, peer-to-client bindings, method grants and resource authorization |
| [postgres](postgres/README.md) and [migrate](postgres/migrate/) | Verified pgx pool, bounded acquisition, transaction outcomes and a separate migration runner | Queries, time budgets, atomic boundary, SQL history and grants |
| [idempotency](idempotency/README.md) | Receipt lookup and election of a single writer | Key scope, semantic equality, retention and current access to a saved decision |
| [redis](redis/README.md) and [redis/display](redis/display/README.md) | go-redis client, DNS/IP TLS limits, freshness horizon, envelope validation, admission caps and best-effort invalidation | [Display projection](../../examples/notes/internal/notes/display.go), keys, `MaxAge`, authorization, primary queries and pool reservation |
| [jobs](jobs/README.md) | [Transactional enqueue](jobs/enqueue/), [River migrations](jobs/migrate/), workers and recovery | Job kinds, deadlines, external effects and safe retries |
| [providerhttp](providerhttp/README.md) | Hardened external HTTPS `*http.Client` (no proxy, no redirects, explicit CA option, bounded pool), single-attempt `DoNonEmpty` dispatch with fail-closed pre-send classification and bounded body reading | Endpoint policy, retry and inquiry rules, idempotency keys, request hashing, JSON decoding and provider error mapping |
| [mail](mail/README.md) | [Transactional mail enqueue](mail/enqueue/), versioned [templates](mail/template/), [delivery worker](mail/worker/), [Resend HTTPS client](mail/resend/), [local Resend worker](mail/resendworker/) and [operator recovery](mail/recover/) | Recipient source, eligibility rules, templates, sender domain and provider credentials |
| [event](event/README.md) and [jetstream](jetstream/README.md) | Binary CloudEvents mapping, connection, publication and durable subscription | Payloads, subjects, producers, ordering and retention |
| [outbox](outbox/README.md) | [Record](outbox/record/) publication intent in PostgreSQL and [relay](outbox/relay/) it separately | Which transition creates an event, its immutable contents and allowed destination |
| [inbox](inbox/README.md) | [Consume](inbox/consume/) with local deduplication and acknowledgement after commit. Use [runner](inbox/runner/) for subscriber startup, permission checks and shutdown. | Consumer identity, local mutation, required follow-up and handling conflicts |

## Composition rules

* A stateless HTTP operation needs no store. A client calling a peer needs no local RPC server.
* Use delegated user identity when a downstream unary RPC service must act on behalf of an authenticated end user. Keep monolith calls in process and non-user RPCs on `ServiceOnly` mTLS.
* Reuse the pool for a given database, process, role and purpose. Keep migration, application and worker credentials separate.
* An optional cache must leave authoritative writes independent of cache availability.
* A local job needs PostgreSQL and River. Add a relay and broker when another service must receive a durable event. The API can commit a publication obligation during a broker outage.
* An Inbox consumer needs its own database and subscription. Add an Outbox there only for required follow-up events.

Keep [test fixtures](../../tests/fixtures/) outside portable packages, including their tests. See [source ownership](../../docs/decisions/003-distribution.md) for porting changes between independent products.
