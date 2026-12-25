# Capability catalog

[Action and test index](../../README.md#create-a-product) · [Copy guide](../../docs/development/README.md) · [Architecture](../../docs/architecture/README.md)

Modular Go library: [copy whole or selected packages](../../docs/development/README.md#use-a-pattern-in-a-product) with dependencies and portable tests; share one copy across callers. Commands open only needed resources (e.g., an API uses [outbox/record](outbox/record/) without importing [outbox/relay](outbox/relay/)).

| Reuse | Supplied by package | Decided by product |
| --- | --- | --- |
| [runtime](runtime/) (`local`), [endpoint](endpoint/), [web](web/) | Typed config, address validation, allowlisting logs, `op_ref` correlation, HTTP admission, TLS, shutdown | Listener exposure, startup budget, operations, readiness |
| [telemetry](telemetry/) | Opt-in TLS 1.3 OTLP/HTTP trace/metric export, bounded non-blocking flush, redacted errors | Enabling export, collector endpoint, trust root, sampling ratio |
| [recovery](recovery/) | Config and cancellation for one-shot commands | Who runs repairs, result verification |
| [peer](peer/) | Unary connections, deadline reserve, workload trust | Allowed peers, required answers, response checks, lifecycle |
| [Bearer](identity/bearer/), [browser](identity/browser/) | Token verification, RFC 8693 exchange, optional OIDC sessions | Enrollment, account mapping, resource permissions, revocation |
| [delegation](delegation/README.md) | RFC 8693 caller exchange, mTLS peer-to-client gRPC guard | Target audiences, peer-to-client bindings, method grants, resource authorization |
| [postgres](postgres/README.md), [migrate](postgres/migrate/) | Verified pgx pool, bounded acquisition, transaction outcomes, separate migration runner | Queries, time budgets, atomic boundary, SQL history, grants |
| [idempotency](idempotency/README.md) | Receipt lookup, single-writer election | Key scope, semantic equality, retention, current access to saved decision |
| [redis](redis/README.md), [redis/display](redis/display/README.md) | go-redis client, DNS/IP TLS limits, freshness horizon, envelope validation, admission caps, best-effort invalidation | [Display projection](../../examples/notes/internal/notes/display.go), keys, `MaxAge`, authorization, primary queries, pool reservation |
| [jobs](jobs/README.md) | [Transactional enqueue](jobs/enqueue/), [River migrations](jobs/migrate/), workers, recovery | Job kinds, deadlines, external effects, safe retries |
| [providerhttp](providerhttp/README.md) | Hardened external HTTPS `*http.Client` (no proxy/redirects, explicit CA option, bounded pool), single-attempt `DoNonEmpty`, fail-closed pre-send classification, bounded body read | Endpoint policy, retry/inquiry rules, idempotency keys, request hashing, JSON decoding, provider error mapping |
| [mail](mail/README.md) | [Transactional enqueue](mail/enqueue/), versioned [templates](mail/template/), [delivery worker](mail/worker/), [Resend HTTPS client](mail/resend/), [local Resend worker](mail/resendworker/), [operator recovery](mail/recover/) | Recipient source, eligibility, templates, sender domain, provider credentials |
| [event](event/README.md), [jetstream](jetstream/README.md) | Binary CloudEvents mapping, connection, publication, durable subscription | Payloads, subjects, producers, ordering, retention |
| [outbox](outbox/README.md) | [Record](outbox/record/) publication intent in PostgreSQL; [relay](outbox/relay/) separately | Event-creating transition, immutable payload, allowed destination |
| [inbox](inbox/README.md) | [Consume](inbox/consume/) (local deduplication, post-commit ACK); [runner](inbox/runner/) (startup, grants, shutdown) | Consumer identity, local mutation, follow-up events, conflicts |

## Composition rules

* Stateless HTTP needs no store; peer clients need no local RPC server.
* Use delegated user identity only when downstream unary RPC acts for an authenticated user; keep monolith calls in process and non-user RPCs on `ServiceOnly` mTLS.
* Reuse one pool per database, process, role, and purpose; separate migration, app, and worker logins.
* Keep authoritative writes independent of optional cache availability.
* Local jobs need PostgreSQL + River; add relay + broker for durable cross-service events (API commits obligations during broker outages).
* Each Inbox consumer owns its database and subscription; add Outbox only for required follow-ups.

Keep [test fixtures](../../tests/fixtures/) outside portable packages (including tests); see [source ownership](../../docs/decisions/003-distribution.md).
