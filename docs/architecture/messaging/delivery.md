# Relay, JetStream and Transactional Inbox

[Stage 4 guide](README.md) · [Draft sequence](draft.md) · [Wire format](contracts.md) · [Jobs](jobs.md) · [Recovery](recovery.md)

## Publish a retained fact

A separate Orders worker claims jobs from a bounded `publish` queue. The API has no broker connection or credentials. Every attempt does the following.

1. Validate job version, event binding, route, immutable attributes and payload digest.
2. Start a fresh bounded execution context. Recover the exact saved bytes and approved trace context.
3. Set `Nats-Msg-Id` equal to `ce-id` and request the [saved destination](contracts.md#stored-publication) with `WithExpectStream`. Avoid a stream-wide last-message precondition for independent concurrent jobs. An intervening unrelated publication must not invalidate E.
4. Call synchronous `PublishMsg` outside a PostgreSQL transaction.
5. Require a successful PubAck for the expected stream with a positive sequence. A connection write alone cannot earn completion.
6. Record safe confirmation details and complete the job only after that check. [River MetadataSet](https://github.com/riverqueue/river/blob/v0.51.2/metadata.go) can retain stream, sequence and duplicate flag with the attempt outcome. Mutable metadata aids diagnosis. The completed state and actual retained evidence matter during recovery.

| Interruption | What the next worker knows | Action |
| --- | --- | --- |
| Broker offline | No confirmed acceptance | Retry the same job |
| Message accepted and PubAck lost | Sending might have succeeded | Republish the same identity and bytes |
| Relay killed after PubAck and before River completion | JetStream may already have delivered it | Rescue and repeat the original job, or reconcile if exhausted |

[Server 2.15.4](https://github.com/nats-io/nats-server/blob/v2.15.4/server/stream.go#L7124-L7144) can return the original sequence with `Duplicate=true` for a known message ID. Accept that response for a verified repeat of an immutable publication. It causes no new delivery. The broker compares IDs within the stream and can hide a conflicting body inside the duplicate window. Outside the window, different sequences can carry the same occurrence. Protect the producer binding and always check the receiving ledger.

River owns bounded, jittered publication retries. [nats.go 1.56.0](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/publish.go#L271-L294) also retries no-responder errors, by default twice. Start with [WithRetryAttempts(0)](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/jetstream_options.go#L718-L729), an explicit deadline and bounded reconnect buffering. A reconnect is transport recovery. Account for all outbound attempts when measuring load. Revisit faster retries only with measurements. See [AWS on timeout, backoff and jitter](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/).

## Deployment-owned stream and access

| Setting | Initial profile |
| --- | --- |
| Name and subjects | `ORDERS`, initially `orders.drafted.v1` |
| Storage and retention | File, LimitsPolicy, DiscardNew |
| Bounds | Set MaxAge, MaxBytes, MaxMsgs and MaxMsgSize. Align event limits with actual headers, body and server limits |
| Duplicate window | Set explicitly. Test repeats on both sides |
| Replicas | One file-backed local node. Three replicas across independent failure domains for the production reference |
| Administration | Runtime cannot purge, delete or silently replace streams or consumers |

[LimitsPolicy](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/stream_config.go#L624-L644) keeps one subscriber's ACK from retiring history another needs. A new subscription can start at an agreed retained boundary. WorkQueuePolicy addresses competing claimants for a single task, which River already handles here. DiscardNew rejects new writes at capacity while age expiry continues. Rejected publications remain in PostgreSQL. Size both layers together using the [capacity model](operations.md).

A single node exercises restart and limits. It cannot prove failover. [NATS replication and disk sync](https://docs.nats.io/learn/clustering/replication-and-r3) distinguish quorum acceptance from fsync. Set sync policy explicitly. Qualify `sync_interval: always` against write latency and throughput on the target hardware for a strict loss budget. Neither replication nor PubAck protects against every correlated failure, mistaken purge or restore. The database owner must similarly qualify PostgreSQL `synchronous_commit` and [replication](https://www.postgresql.org/docs/18/warm-standby.html#SYNCHRONOUS-REPLICATION). Losing an asynchronously replicated primary can erase a previously acknowledged decision.

Use the deployment's pinned NATS CLI and reviewed desired configuration. Runtime verifies compatibility and reports drift. Provisioning identities manage stream subjects, durable names, limits, permissions, trust roots and credentials.

| Identity | Permission to qualify |
| --- | --- |
| Producer API | No NATS identity |
| Relay | Publish only authorized subjects, subscribe to its replies for PubAck |
| Consumer | Pull from its named durable, receive the replies, send ACKs and required progress signals, minimal metadata reads |
| Recovery | Read approved retained history and advisories, including exact sequence lookup |
| Provisioner | Manage the approved resources and policies |
| Operator | Separate authorized inspection, replay and disposition privileges |

Exercise actual JetStream API, reply and ACK subjects under each identity. Avoid a blanket `$JS.API.>` grant. A stream lookup may expose subjects beyond a delivery filter. Limit recovery credentials to an acceptable stream trust boundary. Follow [NATS authorization](https://docs.nats.io/learn/security/authorization), [SECURITY.md](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/SECURITY.md) and [ADR 004](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/004-contracts.md). Outside isolated tests require verified TLS, approved workload identities, service-to-service mutual TLS, scoped secret files and rotation tests.

### Isolate replies by role

Configure a provisioned, distinct prefix with [nats.CustomInboxPrefix](https://github.com/nats-io/nats.go/blob/v1.56.0/nats.go#L1763-L1774). For example pass `_INBOX.orders_pub` to the publisher and permit subscriptions under `_INBOX.orders_pub.>`. Use separate roots for `audit_sub`, `audit_recovery` and `js_provisioner`. The wildcard belongs only in the permission. [Pull subscriptions](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/pull.go#L305-L306) also use the connection's reply inbox. This isolates roles, not replicas sharing one credential.

Verify PubAck, named pull, DoubleAck, metadata and authorized recovery lookup with each actual client. Deny a different role's reply prefix, unauthorized publication, consumer management and unselected history reads. Test a mismatched client prefix as a negative control. Derive the precise subject permissions from the deployed account and API mode. Use ordinary GetMsg when authorized. Direct reads and AllowDirect require separate qualification.

## Independent subscriptions

Use `AUDIT_ORDER_DRAFTED` as a durable name and `audit.order_drafted` as the logical subscriber. Both Audit replicas compete on that durable and use the same Inbox scope. A different business projection has its own durable and logical identity. Hostnames, pod names, deployment IDs and binary versions do not define either. Changing the logical identity opens a new history and requires a deliberate rebuild with external effects fenced.

| Consumer field | Rule |
| --- | --- |
| Durable pull with explicit ACK | Provision once and bind by name. Define the start boundary and allowed subject filters |
| MaxDeliver | Finite attempts with [last-delivery reconciliation](recovery.md) |
| MaxAckPending | Bound across the durable by available database and processing capacity |
| Pull batches and buffering | Bound messages and bytes. Include waiting behind earlier messages in the deadline |
| AckWait and BackOff | Cover normal processing or signal bounded progress. First BackOff entry overrides AckWait |
| Replicas and inactivity | Preserve required durable state through target failures and idle periods. Prevent automatic deletion within the contract |

[ConsumerConfig](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/consumer_config.go#L140-L192) and [NATS redelivery rules](https://docs.nats.io/learn/jetstream/acknowledgment) distinguish expiry from negative acknowledgement. A bare NAK can redeliver immediately even with BackOff. Use `NakWithDelay` for known transient failure or leave an uncertain outcome eligible for timeout redelivery. Send `InProgress` only while bounded work is genuinely running.

Validate the **effective** server configuration after provisioning. For finite MaxDeliver reject a longer BackOff list and ensure its first interval covers the admitted processing budget, including buffered wait, or qualify bounded progress signals. Check that the selected pull limits, MaxAckPending and available database slots are compatible across replicas. Use measured bounds from [operations](operations.md). Do not use bare NAK for transient backoff.

The Inbox sets the negative acknowledgement delay explicitly. Delivery one uses the first BackOff entry. Later deliveries use the corresponding entry or repeat the last one. Without BackOff the worker uses AckWait. The worker subtracts up to 10% jitter without going below the handler budget. Include processing time and each delay when sizing the reconciliation window.

## Local commit and duplicate handling

| Subscriber-owned object | Required data |
| --- | --- |
| `app.inbox` | Primary key `(logical_consumer, event_id)`, subject, immutable attributes including original `ce-time`, payload SHA-256 and application time. Keep physical source coordinates with their generation for diagnosis |
| `app.audit_entry` | Saved business snapshot and event reference. Protect the domain's own uniqueness where appropriate |
| `app.inbox_quarantine` | Complete retained delivery, reason and recovery state |
| `app.inbox_reconcile_gaps` or equivalent owner record | [Unverified history ranges](recovery.md#unverified-history) beyond the available source. Keep separate from missing business revisions |
| `app.pending_event` | Only for a subscriber that must hold gaps for predecessors |

This key assumes the globally unique UUIDv7 profile. Namespace the event identity explicitly if a product changes that assumption. A global processed flag would suppress independent consumers.

1. Validate the transport identity, envelope, version and typed payload before business processing. Preserve invalid deliveries for [quarantine](recovery.md).
2. Begin a local pgx transaction. Attempt `INSERT ... ON CONFLICT DO NOTHING` on the Inbox key. A preflight lookup alone cannot prevent races.
3. On success save the receipt and apply the effect on that handle. Include any mandatory follow-up via InsertTx. Commit before acknowledging. Audit without follow-up needs no River client.
4. On conflict read the committed receipt in a subsequent statement. Compare subject, all immutable attributes and the original payload digest. Equality allows acknowledgement without repeating the mutation. Preserve conflicting evidence in a durable quarantine before Term. Never overwrite the winner. The first valid-looking winner of a race may still be factually wrong. Ask the producer to reconcile.
5. On rollback or an uncertain commit leave delivery recoverable. On a confirmed decision use a bounded `DoubleAck(ctx)` to observe server confirmation. A lost response permits redelivery. The effect stays committed. [Term and ordinary ACK](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/message.go#L364-L456) have different confirmation semantics.

```mermaid
sequenceDiagram
    participant A as Audit A
    participant B as Audit B
    participant D as Audit PostgreSQL
    A->>D: Insert Inbox E
    D-->>A: Inserted
    B->>D: Insert Inbox E
    Note over B,D: Wait for A
    A->>D: Insert audit entry
    A->>D: COMMIT
    D-->>B: Conflict
    B->>D: SELECT Inbox E
    D-->>B: Same digest and attributes
    B->>B: Skip the mutation
    Note over D: One committed effect
```

If A rolls back after the receipt insertion, B can win. Confirm that there is only one mandatory continuation as well as one visible row. See the [Inbox contract](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/internal/platform/inbox/README.md).

## External effects

A payment can succeed before a local transaction containing a provider call rolls back. The next delivery could charge again. A future [Payments](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/services/payments/README.md) implementation should separate three decisions.

1. Commit Inbox, payment intent, stable provider key and River job together.
2. Contact the provider outside the database transaction with that key and retain a reconcilable provider reference.
3. Persist a confirmed terminal result and its follow-up event atomically.

Lost replies leave an uncertain intent. Inquire under the original reference or use the provider's documented safe repetition protocol. If neither is available, hold for investigation. Release only the [matching reservation](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/services/inventory/README.md) after evidence authorizes compensation. A late success and repeated release must be safe.

[Grab's operational account](https://engineering.grab.com/turbocharging-grabunlimited-with-temporal) illustrates why expiring ownership cannot protect an external effect alone. Stage 4 demonstrates durable continuation and can use a simulator to challenge any external claim. The full [choreography](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/saga-choreography.md) belongs to Stage 5.
