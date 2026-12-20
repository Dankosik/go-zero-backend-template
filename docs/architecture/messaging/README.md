# Stage 4 — Messaging design and implementation guide

**Design and local implementation, 20 December 2026.** See the [acceptance boundaries](ownership.md) and [qualification record](qualification.md) for current evidence. The design describes intended behavior. A service can choose durable jobs, publication, a subscription or a combination. A neighboring API must still build, test and run without storage or broker credentials. The shop is a way to challenge these promises. It stays out of product exports.

**First change.** Establish the [verification contract](verification.md) and qualify [worker grants and River migrations](postgres.md) on the existing Data path. Then save a draft with a [scheduled expiry check](jobs.md#draft-expiry), stop every process and restart after the deadline. Prove a single transition and show that an extension defeats an obsolete worker without NATS. The [14-PR plan](implementation.md) gives dependencies, exit criteria and rollback for each step.

## Reading map

Use the [Stage 4 task checklist](tasks.md) to pick an implementation task, find its prerequisites and check its result.

Start with the [second design review and decision record](review.md) for what changed, which alternatives were rejected and what evidence would reopen them. The section numbers below refer to the first review. These pages incorporate the follow-up decisions and remain a design for future implementation.

| Design question | Read | Review sections |
| --- | --- | --- |
| What exists and which choices are binding? | This page and [baseline and evidence](baseline.md) | 1–4, 25–26 |
| What happens between HTTP acceptance and the last ACK? | [Draft, replay and transaction boundaries](draft.md) | 5–7 |
| What bytes may cross the wire and how can versions overlap? | [Event contracts and evolution](contracts.md) | 8, 11 |
| Who retries, stores and acknowledges a delivery? | [Relay, JetStream and Inbox](delivery.md) | 9–10, 15, 18 |
| How do delayed tasks survive a restart and a change of leader? | [River jobs](jobs.md) | 12 |
| Who finds the last missing delivery and repairs a restore? | [Quarantine, reconciliation and recovery](recovery.md) | 13, 24 |
| How does a service introduce River into an existing database? | [PostgreSQL release and privileges](postgres.md) | 14 |
| How much work can we accept, recover and observe? | [Operations and lifecycle](operations.md) | 16–17, 22 |
| How does an adopter select, generate, upgrade and remove a capability? | [Product integration](product.md) | 19–21 |
| What should an operator observe under each fault? | [Failure and recovery matrix](failures.md) | 23 |
| Which claims can a disposable run, CI and a deployment owner establish? | [Verification and release](verification.md) | 27–29 |
| Which decisions need approval and where can each change stop? | [Implementation plan and open questions](implementation.md) | 30–33 |

Use the [roadmap](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/roadmap.md), [ownership rules](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/architecture/README.md), [technology register](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/technology.md) and [decision index](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/README.md) at the reviewed revision as the starting point. Check the current owners, code, available commands and release evidence before relying on any proposed feature. [ADR 005](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/005-delivery-profile.md) supersedes ADR 002. This proposal leaves accepted decisions and roadmap status unchanged.

## One local promise at a time

When Orders saves a draft it saves the reply and the obligation to publish in the same PostgreSQL transaction. A worker can deliver later. A subscriber records the event identity and its effect in its own transaction before it acknowledges. A local timer that must survive process loss uses the same durable queue without the broker.

| Need | Mechanism | Required resources |
| --- | --- | --- |
| Harmless periodic read, missed ticks acceptable | Service loop with a timer after completion | Process only |
| Durable local task or delay | River on the owner's database | PostgreSQL |
| Required event | River InsertTx, a dedicated publication queue and a separate relay | API uses PostgreSQL. Relay also uses JetStream |
| Independent local reaction | Durable pull consumer and transactional Inbox | JetStream and subscriber PostgreSQL |
| Mandatory follow-up | InsertTx in the effect transaction | Add River and, for an event, a relay to that owner |

```mermaid
flowchart LR
    Client[Client] --> API
    subgraph Orders["Orders service"]
        API["orders/orders · REST"]
        Relay["orders/orders-worker · relay"]
        Jobs["Optional local jobs"]
        subgraph OP["Orders PostgreSQL"]
            Draft[(Drafts)]
            Receipts[(Saved replies)]
            River[(River jobs)]
        end
        API --> Draft
        API --> Receipts
        API --> River
        River --> Relay
        River --> Jobs
    end
    API -->|New intent only| Catalog[Catalog zrpc]
    subgraph N["NATS JetStream"]
        Events[("ORDERS · orders.drafted.v1")]
        Advisory[(JS_ADVISORIES)]
    end
    Relay -->|Publish and PubAck| Events
    subgraph Audit["Audit service"]
        Consumer["audit/audit · durable pull"]
        Recovery["Reconcile and redrive"]
        subgraph AP["Audit PostgreSQL"]
            Inbox[(Inbox)]
            Effects[(Audit entries)]
            Quarantine[(Quarantine)]
        end
        Consumer --> Inbox
        Consumer --> Effects
        Consumer --> Quarantine
        Recovery --> Quarantine
        Recovery --> Inbox
    end
    Events --> Consumer
    Events --> Recovery
    Advisory --> Recovery
    Events --> Other[Independent subscriber]
    Solo[Standalone API]
```

A shared local PostgreSQL server may host separate databases and roles. No service imports another service's implementation, reads its tables or migrates its database. Each command has its own image, configuration and lifecycle. A service can reuse its own code across commands while keeping dependencies separate.

## Guarantees and limits

| Promise | Where it is earned | Condition that breaks it |
| --- | --- | --- |
| One accepted outcome per intent | Unique scoped request key and saved decision committed with the mutation | Lost history, changed identity scope or replay beyond retention |
| One publication obligation per winning decision | One pgx transaction including InsertTx | A second write path or loss of the PostgreSQL history |
| API available during broker outage | Local enqueue with capacity remaining | Database unavailable or admission closed before exhaustion |
| Retryable publication | River retries, rescue and an owner for exhausted work | No qualified leader, no retained source, unrepaired failure or exhausted capacity |
| Independent subscriptions | Limits stream, distinct durable consumers | Missing history before a subscriber can recover |
| At most one local application | Stable logical consumer and event ID, unique Inbox key and local effect in one commit | Ledger lost, forgotten or bypassed, or one fact given two IDs |
| Exactly one audit entry in the successful example | At most one application plus successful initial or recovered processing | A permanently unresolved event may have zero effects |
| Restart-safe delayed work | Persisted deadline, recovering scheduler and conditional local effect | Database history lost, progress blocked or obsolete decision accepted |
| Stale work rejected | Revision and legal transition checked at the owner | Checks cover only the state participating in that decision |
| Recoverable exhaustion | Retained jobs, quarantine and independent reconciliation | Detection or capture occurs after all usable copies expire |
| Compatible rollout | Additive schema, readers first and retained decoders | Unsupported version or backlog outliving reader support |

There is no global exactly-once transaction across stores or providers. The design promises neither global nor automatic per-entity order, exact wall-clock execution, infinite retention, automatic convergence of independently restored stores, nor rollback across an incompatible write. A timeout ends a wait. Its caller still needs evidence of the outcome.

## Alternatives and reversal conditions

| Choice | Benefit and cost | Reconsider when |
| --- | --- | --- |
| River job as Outbox | One atomic enqueue plus scheduling and recovery. Relies on schema-wide River maintenance and bounded PostgreSQL history | Independent archival, sequencing, narrower privileges or retention requires its own records |
| Separate PostgreSQL Outbox | Direct control of history and sequencing. Own leasing, fairness, cleanup, progress and repair | Those controls become requirements |
| Watermill Forwarder | Portable routing with another SQL forwarding model. An earlier open transaction blocked the tested reader | Multiple transports justify another delivery mechanism |
| CDC with Debezium | Independent log reader. Operate slots, WAL retention, connector offsets and sink recovery | An existing CDC platform or measured replay workload justifies it |
| PostgreSQL only | Least infrastructure for local work. Independent subscribers need their own progress and retention protocol | There are no independent subscribers |
| Direct send or JetStream alone | Simple for expendable notices. A crash can separate a business commit from publication | The notice can be lost |
| RabbitMQ quorum queues | Work routing and dead lettering, with a different replay model | Existing AMQP requirements dominate |
| Kafka | Partition ordering and long history. Operate partitions, retention and a cluster | Measured throughput or replay needs and an experienced team justify it |
| Temporal | Durable orchestration and waits. Adds workflow versioning and a service plane | Long-running coordinated processes need a central owner |
| Unlimited MaxDeliver | Avoids the finite last delivery, still needs poison handling and expiry protection | The finite retry decision in ADR 005 is reopened |

Compare the [Outbox study](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/transactional-outbox.md) with [Zalando's experience of replication slots and runaway WAL](https://engineering.zalando.com/posts/2025/12/contributing-to-debezium.html). The [incident.io investigation](https://incident.io/blog/intermittent-downtime) also shows how a crashing event handler can take down web traffic in a shared process. Their best-effort purge was acceptable for their workload. Required publications here must remain recoverable.
