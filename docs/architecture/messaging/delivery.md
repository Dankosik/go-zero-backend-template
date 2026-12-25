# Relay, JetStream and Transactional Inbox

[Messaging guide](README.md) · [Contracts](contracts.md) · [Jobs](jobs.md) · [Recovery](recovery.md) · [Operations](operations.md)

Go APIs and shared runners live in [outbox](../../../internal/platform/outbox/README.md), [jetstream](../../../internal/platform/jetstream/README.md), and [inbox](../../../internal/platform/inbox/README.md).

## End-to-end delivery and winning transaction

Orders commits draft, replayable reply, and publication job atomically; fulfillment starts only on placement, and audit completion requires reading Audit directly.

```mermaid
sequenceDiagram
    autonumber
    actor U as Buyer
    box Orders API process
        participant A as API replica
    end
    participant C as Catalog gRPC
    box Orders PostgreSQL
        participant P as Draft, receipt and River
    end
    box Orders worker process
        participant R as River relay
    end
    participant J as JetStream ORDERS
    box Audit process
        participant W as Durable pull worker
    end
    box Audit PostgreSQL
        participant D as Inbox and audit entries
    end
    U->>A: Save draft under K
    A->>A: Authorize and validate
    A->>P: Look up K
    P-->>A: Miss
    A->>C: Check product and expected price
    C-->>A: Authoritative offer snapshot
    rect rgb(226, 242, 255)
        A->>P: BEGIN pgx.Tx
        A->>P: Insert draft under scoped key K
        A->>P: River InsertTx for E and scheduled expiry
        A->>P: Save reply and publication binding
        A->>P: COMMIT
        P-->>A: Success
    end
    A-->>U: 201 with saved draft
    R->>P: Claim publication job
    R->>J: Publish E
    J--xR: Broker offline
    R->>P: Schedule retry
    Note over R,J: JetStream recovers
    R->>P: Claim again
    R->>J: orders.drafted.v1, E, original bytes
    J-->>R: PubAck, stream and sequence
    R->>P: Record job completion
    W->>J: Pull
    J-->>W: Deliver E
    rect rgb(225, 247, 232)
        W->>D: BEGIN pgx.Tx
        W->>D: Insert logical consumer and E
        W->>D: Insert audit entry
        W->>D: COMMIT
        D-->>W: Success
    end
    Note over W: SIGKILL before ACK
    Note over W,J: Restart with the same durable
    W->>J: Pull
    J-->>W: Redeliver E
    W->>D: Check Inbox and content
    D-->>W: Already applied and equal
    W->>J: DoubleAck
    J-->>W: ACK confirmed
    Note over D: One Inbox row and one audit effect
```

All network calls stay outside both colored transactions; JetStream may dispatch `E` and Audit may commit before River marks the relay job complete.

| Orders table | Owned facts |
| --- | --- |
| `app.order_draft` | Draft ID, buyer, accepted snapshot, state, revision, optional expiry deadline |
| `app.draft_request` | Scoped unique `K`, meaningful input, comparison version, reply, draft ID, event binding, integrity evidence |
| `app.river_job` & `app.river_*` | Queue, versioned kind, immutable args, attempts, state, schedule, River maintenance/queues/leadership |
| Recovery decisions | Operation identity, reason, authority, actor, outcome |

Keep event bindings readable post-cleanup (no long-lived FK blocking River job cleanup). [Orders repository](../../../examples/messaging/orders/internal/repository/draft.go) runs one Read Committed native `pgx.Tx`:

```text
BEGIN Read Committed on native pgx.Tx
INSERT app.order_draft under scoped K ON CONFLICT DO NOTHING
if loser:  SELECT committed receipt in next stmt -> compare intent, ROLLBACK, return snapshot or 422
if winner: allocate E & encode bytes once -> River InsertTx (publish + expiry) -> save app.draft_request -> COMMIT
```

Check every step (including encoding) and roll back pre-commit errors with a fresh bounded cleanup context—no participant touches the pool directly. [Enqueue client](../../../internal/platform/jobs/enqueue/client.go) passes [`riverpgxv5.New(nil)`](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/river_pgx_v5_driver.go#L48-L65) to disable standalone inserts/worker startup; the business unique constraint elects the winner independently of River uniqueness.

## Publish a retained fact

A separate Orders worker fetches bounded queue `publish` (API holds no NATS creds). Each attempt: (1) validates version, binding, route, immutable attrs, SHA-256; (2) starts fresh bounded ctx with saved bytes & approved `traceparent`; (3) sets `Nats-Msg-Id = ce-id` + `WithExpectStream` for [saved destination](contracts.md#stored-publication) (never a stream-wide last-message precondition); (4) runs sync `PublishMsg` outside SQL tx; (5) requires `PubAck` on expected stream with positive seq; (6) records diagnostic stream/seq/duplicate via [River `MetadataSet`](https://github.com/riverqueue/river/blob/v0.51.2/metadata.go) and completes job (completed state + retained evidence govern recovery).

| Interruption | Next worker state | Action |
| --- | --- | --- |
| Broker offline | Unconfirmed | Retry same job |
| Accepted, `PubAck` lost | Acceptance unknown | Republish identical `E` and bytes |
| Killed post-`PubAck`, pre-completion | May already be delivered | Rescue & retry original job, or reconcile if exhausted |

* **Deduplication ([`nats-server v2.15.4` `stream.go#L7124-L7144`](https://github.com/nats-io/nats-server/blob/v2.15.4/server/stream.go#L7124-L7144)):** Returns original seq with `Duplicate=true` for a known `Nats-Msg-Id` without redelivery. Accept for verified repeats; dedup can mask conflicting bodies inside the window, while retries outside get distinct sequences—protect producer bindings and verify in Inbox.
* **Retry ownership ([`nats.go v1.56.0` `publish.go#L271-L294`](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/publish.go#L271-L294)):** Client defaults to 2 no-responder retries. Use [`WithRetryAttempts(0)`](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/jetstream_options.go#L718-L729), explicit deadline, and bounded reconnect buffer so River owns jittered retries ([AWS backoff/jitter](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/)). Include transport reconnects in load budgets.

## Deployment-owned stream and access

| Setting | Initial profile |
| --- | --- |
| Name & subjects | `ORDERS`, initially `orders.drafted.v1` |
| Storage & retention | File, [`LimitsPolicy`](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/stream_config.go#L624-L644), `DiscardNew` |
| Bounds | Explicit `MaxAge`, `MaxBytes`, `MaxMsgs`, `MaxMsgSize` aligned with headers/body/server |
| Duplicate window | Explicit; test repeats inside & outside |
| Replicas | 1 local file node; deployment owner tests replication across failure domains |
| Admin | Runtime cannot purge, delete, or silently replace streams/consumers |

`LimitsPolicy` keeps one subscriber's ACK from deleting another's history (`WorkQueuePolicy` targets single-claim work, handled by River). `DiscardNew` rejects writes at capacity while age expiry continues—rejected pubs remain in PG ([operations.md](operations.md)).

**Sync vs quorum:** Single nodes cannot prove failover. [NATS replication & disk sync](https://docs.nats.io/learn/clustering/replication-and-r3) separate quorum from fsync: qualify `sync_interval: always` against target hardware latency/throughput for strict loss budgets, and likewise qualify PostgreSQL `synchronous_commit` + [synchronous replication](https://www.postgresql.org/docs/18/warm-standby.html#SYNCHRONOUS-REPLICATION) (async primary loss erases acknowledged writes). Provision via pinned NATS CLI & reviewed config; runtime checks compatibility and reports drift.

| Identity | Permissions to qualify |
| --- | --- |
| Producer API | No NATS identity |
| Relay | Publish authorized subjects only; subscribe own reply prefix for `PubAck` |
| Consumer | Pull named durable, receive replies, send ACKs/progress, minimal metadata |
| Recovery | Read approved retained history & advisories, incl. exact sequence lookup |
| Provisioner | Manage approved streams, consumers, subjects, limits, credentials |
| Operator | Separate authorized inspection, replay, disposition rights |

Avoid blanket `$JS.API.>`; stream lookups can expose unselected subjects, so bind recovery creds to stream trust boundaries ([NATS auth](https://docs.nats.io/learn/security/authorization), [SECURITY.md](../../../SECURITY.md), [ADR 004](../../decisions/004-contracts.md)). Outside isolated tests require verified TLS, mTLS, workload IDs, scoped secrets, and rotation tests.

**Role reply isolation:** Configure [`nats.CustomInboxPrefix`](https://github.com/nats-io/nats.go/blob/v1.56.0/nats.go#L1763-L1774) per role (e.g. `_INBOX.orders_pub` with ACL `_INBOX.orders_pub.>`; separate roots for `audit_sub`, `audit_recovery`, `js_provisioner`; wildcard in ACL only). [`pull.go#L305-L306`](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/pull.go#L305-L306) also uses the connection inbox. Isolates roles, not replicas sharing one cred. Test negative controls (peer prefix, unauthorized publish, consumer mgmt, unselected history, mismatched prefix). Use `GetMsg`; `AllowDirect` needs separate qualification.

## Independent subscriptions and Inbox

Durable `AUDIT_ORDER_DRAFTED` maps to logical consumer `audit.order_drafted` (replicas compete on durable, share Inbox scope; separate projections own distinct names; never derive from host/pod/version; renaming opens a new history requiring fenced rebuild).

| Consumer setting | Rule |
| --- | --- |
| Durable pull, explicit ACK | Provision once, bind by name; fix start boundary & subject filters |
| `MaxDeliver` | Finite attempts paired with [last-delivery reconciliation](recovery.md) |
| `MaxAckPending` | Bounded across replicas by DB & handler capacity |
| Pull batches & buffer | Bound msgs/bytes; include buffer wait in processing budget |
| `AckWait` & `BackOff` | Cover normal work or bounded `InProgress`; `BackOff[0]` overrides `AckWait` |
| Replicas & inactivity | Survive target failures & idle windows without auto-deletion |

Per [`ConsumerConfig`](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/consumer_config.go#L140-L192) and [NATS ack rules](https://docs.nats.io/learn/jetstream/acknowledgment), bare `Nak` can redeliver immediately even with `BackOff`. Use `NakWithDelay` for known transient faults (delivery 1 uses `BackOff[0]`, later use matching/last entry or `AckWait`, subtracting ≤10% jitter without dropping below handler budget), leave uncertain commits to timeout redelivery, and send `InProgress` only during genuinely running bounded work. Validate **effective** server config post-provisioning: for finite `MaxDeliver`, reject `len(BackOff) > MaxDeliver` and confirm `BackOff[0]` covers processing + buffer wait (or qualify `InProgress`).

| Subscriber object | Required data |
| --- | --- |
| `app.inbox` | PK `(logical_consumer, event_id)`, subject, immutable attrs incl. raw `ce-time`, SHA-256, applied time, physical coords & generation |
| `app.audit_entry` | Saved snapshot, event ref, domain uniqueness |
| `app.inbox_quarantine` | Complete retained delivery, reason, recovery state |
| `app.inbox_reconcile_gaps` | [Unverified ranges](recovery.md#unverified-history), separate from business revision gaps |
| `app.pending_event` | Only for subscribers parking out-of-order successors |

PK `(logical_consumer, event_id)` assumes globally unique UUIDv7 (namespace if changed; never a global processed flag): (1) validate envelope/version/payload pre-work, [quarantine](recovery.md#retain-the-originals) invalid; (2) `BEGIN pgx.Tx`, `INSERT app.inbox ... ON CONFLICT DO NOTHING`; (3) winner commits receipt + effect + mandatory `InsertTx` follow-up pre-ACK (Audit without follow-up needs no River); (4) loser `SELECT`s winner in next stmt, compares subject/attrs/SHA-256 — equal → ACK without repeating, mismatch → commit quarantine pre-`Term` (never overwrite winner; ask producer to reconcile); (5) leave rollback/uncertain unacked, call bounded `DoubleAck(ctx)` on confirmed decision (note [`Term` vs `Ack` semantics (`message.go#L364-L456`)](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/message.go#L364-L456)).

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

If A rolls back post-insert, B wins; verify one mandatory continuation alongside one visible row.

## External effects

Calling a provider inside SQL can charge before DB rollback, causing double charge on redelivery. Split into three decisions:

1. Commit Inbox, payment intent, stable provider key, and River job atomically.
2. Call provider outside SQL with that key and retain a reconcilable provider reference.
3. Commit confirmed terminal outcome and follow-up event atomically.

On lost replies, inquire by original reference or safe-repetition protocol, else hold for investigation. Release only the [matching reservation](../../patterns/research/saga-choreography.md#what-makes-a-release-safe) when authorized; late success and repeated release must be safe. See [Grab's Temporal postmortem](https://engineering.grab.com/turbocharging-grabunlimited-with-temporal), [Projection](../../../examples/messaging/projection/), and Stage 5 [saga choreography](../../patterns/research/saga-choreography.md).
