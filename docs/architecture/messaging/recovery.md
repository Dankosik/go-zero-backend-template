# Quarantine, reconciliation and recovery

[Messaging guide](README.md) · [Contracts](contracts.md) · [Delivery](delivery.md) · [Operations](operations.md) · [Restore runbook](../../operations/restore.md)

Subscribers own every required effect until they prove an applied effect, verified prior outcome, or authorized disposition; all other cases stay visibly unresolved. CLI procedures live in [reconcile](../../../internal/platform/inbox/reconcile/README.md) and [Audit](../../../examples/messaging/audit/README.md) ([controlled redrive](../../../examples/messaging/audit/README.md#controlled-redrive)).

## Durable authority and failure taxonomy

| Boundary | Durable authority & action |
| --- | --- |
| Orders commits, reply lost | Owner DB holds draft, saved reply, River jobs; retry under `K` recovers reply; fence disputed keys on divergent restore |
| Relay sends, `PubAck`/completion lost | River retries identical job/`E`/bytes; post-exhaustion [Orders operator](../../../tests/compatibility/jobs/README.md#orders-operator-procedure) compares decision, stream, and subscriber evidence |
| Audit commits, ACK lost | Inbox + effect commit together; identical redelivery re-ACKs, conflict quarantines; mandatory follow-ups share tx |
| Last pull fails, notice lost | [Independent scan](../../../internal/platform/inbox/reconcile/README.md) compares retained stream against subscriber DB even with handler stopped |
| Provider accepts, reply lost | Provider owns outcome; keep reference, stop sends/compensation, inquire by reference ([mail recovery](../../../internal/platform/mail/recover/README.md), [provider exercise](../../operations/restore.md#qualify-the-deployment)) |

**Rebuildable views vs history-bearing subscribers:** Latest-state views can reload from an authoritative snapshot + post-revision changes while fenced/marked stale, giving up proof of intermediate transitions. Audit needs every fact and [Projection](../../../examples/messaging/projection/) owes a continuation per revision (parking successors, recovering predecessors)—reloading current state hides missing work.

| Failure | Response |
| --- | --- |
| Transient outage, known rollback | Bounded retry, `NakWithDelay` where applicable |
| Unknown `COMMIT`, `PubAck`, or provider outcome | Reconcile under original identity |
| Permanently invalid payload or ambiguous headers | Commit full copy to restricted quarantine pre-`Term` |
| Unsupported version | Quarantine; check reader rollout |
| Conflicting identity reuse | Preserve both records; involve producer |
| Missing predecessor | Park successor; recover causal gap |
| Bad permissions, missing stream, systemic outage | Stop/limit affected path; fix infra |
| River discarded or JetStream `MaxDeliver` | Transfer obligation to named recovery owner |

Alert shared failure patterns separately from single malformed records: [Zalando's December 2026 report](https://engineering.zalando.com/posts/2026/12/fabric-event-streams.html) documents 26 minutes of gateway misrouting returning `404` for valid messages—treating systemic faults as poison diverted good traffic and amplified recovery work.

## Retain the originals

* **Producer:** Retain exhausted River rows (versioned args, bytes, route, attempts, status) + durable decision log (no duplicate producer quarantine). Check status, business decision, confirmed publication, and external outcomes before retry. [`JobRetryTx` (`client.go#L1669-L1692`)](https://github.com/riverqueue/river/blob/v0.51.2/client.go#L1669-L1692) records decision and re-enables terminal states atomically (leaves running untouched; operator-only, verify result, never buyer-triggered).
* **Consumer:** Persist complete originals in [Audit quarantine](../../../examples/messaging/audit/migrations/) before broker expiry:

```text
quarantine_id, logical_consumer
stream, stream_generation, stream_sequence, subject
original_headers, original_payload, payload_sha256
event_id (nullable), failure_class, failure_code
first_seen_at, last_seen_at, attempt_count, recovery_deadline (nullable)
resolution_state, redrive_id
```

Preserve [full multivalue headers](contracts.md#preserve-time-and-header-evidence). Because malformed deliveries may lack `event_id`, key physical copies by `(logical_consumer, stream_generation, stream_sequence)` or retained copy ID. Bump operator-controlled `stream_generation` on stream replacement or divergent restore across advisories, coverage, and quarantine (investigate advisories with unknown generation post-restore). Commit quarantine **before** `Term`—never `Term` on failed/uncertain commit (already-committed copy makes retry safe). Encrypt/restrict copies, omit sensitive payloads from alerts, audit inspection/replay/disposal separately.

## The lost final delivery

Store max-delivery [advisories](https://docs.nats.io/learn/monitoring/advisories-and-events) on `JS_ADVISORIES` and fetch referenced bodies promptly before stream expiry.

**Counterexample (`MaxDeliver=2`):** Attempt 1 fails; attempt 2 dies before `COMMIT`; advisory is lost; later messages succeed. Durable now shows 0 pending, 0 ACK pending, and no Inbox/effect/quarantine for `E` while the stream still holds `E`.

In `nats-server v2.15.4`, [timeout processing (`consumer.go#L6374-L6380`)](https://github.com/nats-io/nats-server/blob/v2.15.4/server/consumer.go#L6374-L6380) calls [`hasMaxDeliveries` (`#L2461-L2485`)](https://github.com/nats-io/nats-server/blob/v2.15.4/server/consumer.go#L2461-L2485) without another pull, emits a one-time advisory, and deletes the sequence from pending; [advisory dispatch (`#L2037-L2054`)](https://github.com/nats-io/nats-server/blob/v2.15.4/server/consumer.go#L2037-L2054) can skip without interest; its [outgoing queue (`stream.go#L8593-L8604`)](https://github.com/nats-io/nats-server/blob/v2.15.4/server/stream.go#L8593-L8604) does not await advisory-stream persistence; [`ConsumerInfo` (`consumer_config.go#L41-L65`)](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/consumer_config.go#L41-L65) reports aggregates only.

### Why AckFloor cannot bound the scan

Hold seq 1 pending via delayed NAK, exhaust seq 2 to `MaxDeliver`, kill its last handler, and lose its advisory. Removing 2 leaves 1 pending, pinning [`moveAckFloor` (`consumer.go#L4040-L4053`)](https://github.com/nats-io/nats-server/blob/v2.15.4/server/consumer.go#L4040-L4053) at `0` and hiding 2 until 1 finishes. Conversely, a timed-out handler can still commit after `AckFloor` advances. Treat `AckFloor` as diagnostic only; scan the full retained interval to captured `LastSeq` using subscription start and filter.

## Reconcile independently

```mermaid
flowchart TD
    T[Scheduled scan] --> H[Capture stream generation and upper bound]
    A[Advisory when available] --> G[Read original sequence]
    H --> S[Scan retained subscription history]
    S --> C[Compare identity and immutable content]
    G --> C
    C --> I{Durable outcome?}
    I -->|Applied| OK[Check equality]
    I -->|Parked| Q[Verify the complete retained copy]
    I -->|Missing| D{Normal processing window elapsed?}
    D -->|No| W[Revisit on next pass]
    D -->|Yes| P[Capture original for investigation]
    P --> R[Repair and replay through the same Inbox]
    R --> V[Prove local outcome before closing]
```

Run `audit/audit-reconcile` ([reconcile README](../../../internal/platform/inbox/reconcile/README.md)) outside the consumer restart loop; monitor last pass, duration, generation, and earliest unresolved deadline externally. Read JetStream outside SQL txs, write via short txs, no cross-service SQL:

* Persist inclusive start, filter, and `stream_generation` at provisioning; capture `FirstSeq`/`LastSeq` at pass start; skip pre-subscription messages; detect generation change before reusing coverage.
* Use exact `GetMsg(ctx, seq)` for advisories and [`WithGetMsgSubject` (`jetstream_options.go#L127-L135`)](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/jetstream_options.go#L127-L135) for small filtered streams (advance `seq + 1` to `LastSeq`; distinguish exhausted range from lookup error).
* Compare against Inbox, parked gaps, and quarantine; revisit active window; capture missing outcomes idempotently post-grace (absence ≠ exhaustion—slow handler may still commit, so recheck Inbox before repair). Repeat full retained scan on modest histories (largest-seen checkpoints skip earlier gaps).
* **Mid-scan expiry:** Reread `FirstSeq` and generation before recording coverage. If `FirstSeq` moves `100 → 101` mid-scan, reading `101` or no match does not prove coverage of `100`—record an unverified range; abandon pass on generation change. Consult producer owner for expired originals; mark lookup errors incomplete and retry before capture deadline (failed lookup ≠ expiry; scans cannot recover events lost from every copy).

## Unverified history

Track coverage per `(logical_consumer, stream_generation, filter)` with start, last completed pass boundary, and active unresolved positions (`app.inbox_reconcile_gaps`: logical consumer, stream, generation, filter, positive ordered inclusive `from`/`to`, detection time, reason, state, resolver, resolution time, note). Completed passes account for all eligible positions—including recorded uncertainty—without resolving them.

Collapse lost spans idempotently: verified coverage ending at `100` with `FirstSeq=500` records the unverified subset of `101–499` excluding proven decisions and pre-subscription history (upper bound in filtered streams, not proof of 399 lost effects). Expired advisory = 1-position case; filtered sequence jumps ≠ loss; separate source gaps from missing business revisions. Alert on open count, oldest age, expiry margin; close only on surviving proof or authorized disposition; never reopen traffic over unexplained gaps.

## Controlled redrive

Locate original, reconcile effects, fix root cause, authorize bounded canary within spare capacity (actor, reason, old ID, scope, attempt budget, date; see [audit-redrive](../../../examples/messaging/audit/README.md#controlled-redrive)). Stop on recurrence, provider uncertainty, or unresolved causal gaps. Never auto-replay malformed/conflicting records or edit evidence in place (business corrections are new linked facts).

```mermaid
stateDiagram-v2
    [*] --> Quarantined
    Quarantined --> Investigating
    Investigating --> RedriveRequested: Authorize and record attempt
    RedriveRequested --> ResolvedRedriven: Local decision and closure commit
    RedriveRequested --> Investigating: Confirmed rollback
    RedriveRequested --> OutcomeUnknown: Lost reply or interrupted attempt
    OutcomeUnknown --> ResolvedRedriven: Verified matching outcome
    OutcomeUnknown --> Investigating: Proven absence after prior attempt settles
    Investigating --> ResolvedDiscarded: Owner disposition recorded
```

1. **Admit:** Atomically claim open case + persist unique attempt ID, actor, time, authorization, consumed budget pre-dispatch (counts starts even after crash); reconcile stale requests first.
2. **Apply:** One local tx locks case, checks active attempt ID, runs normal Inbox + effect + mandatory follow-up, and conditionally marks resolved (matching prior decision closes without re-applying; failed conditional update rolls back).
3. **Known rollback:** Separate short tx records sanitized failure and returns to `Investigating` only if attempt still owns open case (never double-increment).
4. **Unknown outcome:** On lost `COMMIT` reply, inspect case, attempt, Inbox, effect, and continuations on primary under case lock; record uncertainty conditionally without overwriting committed closure, never treat one missing row as rollback, keep open if River already cleaned completed continuation, record conflict only on contradiction, reconcile providers separately.
5. **Disposition:** Discard logs actor, timestamp, reason, affected dependents; never erases original or counts as applied.

**Selective replay & mail invariant:** Replay through affected subscriber's normal validation/auth/revision/Inbox keeping original ID, route, attrs, and bytes—public republish wakes unrelated consumers or gets dropped by dedup ([Monzo selective recovery](https://monzo.com/blog/how-we-built-a-queue-on-top-of-kafka)). Count redrives across transport attempts to prevent poison loops. Once an Inbox tx commits a mail obligation in `app.mail_deliveries`, repeated deliveries or Inbox redrives must ACK the existing receipt without resuming or resetting an uncertain/failed mail delivery; recover mail via [mail recovery](../../../internal/platform/mail/recover/README.md). Recheck blocked successors before releasing them.

## Restore independently backed-up stores

Follow the [restore runbook](../../operations/restore.md) for the full divergence matrix and operator procedure. [PostgreSQL PITR](https://www.postgresql.org/docs/18/continuous-archiving.html) restores a cluster timeline (extract single services from isolated restores on shared servers) while [JetStream DR](https://docs.nats.io/learn/backup-recovery/disaster-recovery) restores an independent broker timeline—Orders (`T1`), JetStream (`T2`), Audit (`T3`), and external providers do not converge automatically. Restore each owner's data, receipts, River jobs, Inbox, effects, quarantines, gaps, decisions, grants, manifests, and decoders from encrypted off-host backups; fence admissions, claims, redrives, external sends, and stale writers; reconcile owner exports in isolation; rebuild disposable caches; repair only proven gaps, record residual unknowns, and measure actual loss and recovery time (backups alone prove neither RPO nor RTO).
