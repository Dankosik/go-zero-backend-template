# Quarantine, reconciliation and recovery

[Messaging guide](README.md) · [Failure matrix](failures.md) · [Retention budgets](operations.md) · [Restore acceptance](verification.md)

The subscriber owns each required effect until it can show an applied effect, a verified prior outcome or an authorized disposition. Keep all other cases visible as unresolved. See the [local checks and deployment exercises](../../operations/restore.md) before relying on these procedures.

## What survives a restart

| Boundary | Durable authority and next action |
| --- | --- |
| Orders commits, reply lost | The owner database holds the winning draft, saved response and River obligations together. A permitted retry uses the same scoped key and intent to recover the reply. A divergent restore can lose that history. Fence disputed keys until the owner establishes the original decision. |
| Relay sends, PubAck or completion lost | River can retry the same authorized job, ID and bytes. A stream may contain more than one physical copy. A matching PubAck proves broker acceptance only. After exhaustion, the [Orders operator](../../../tests/compatibility/jobs/README.md#orders-operator-procedure) compares the saved decision, retained stream and downstream results before authorizing a retry or disposition. |
| Audit commits, ACK lost | The Inbox identity and local effect commit together. Redelivery with identical content can acknowledge the existing outcome. A conflict goes to quarantine. A required follow-up must be in the same commit or a crash could lose it. |
| Last pull fails, notice lost | The [independent scan](../../../internal/platform/inbox/reconcile/README.md) compares retained originals with subscriber evidence even when the handler has stopped. It captures missing work for authorized repair. Expired or conflicting evidence stays unresolved. |
| Provider accepts, reply lost | A provider owns its external outcome. Preserve the attempt and reference, stop further sends and compensation, then inquire under that reference. An absent local result cannot prove provider failure. For transactional email recovery see [mail recovery](../../../internal/platform/mail/recover/README.md); follow the [provider exercise](../../operations/restore.md#qualify-the-deployment) for the actual integration. |

**Rebuildable views.** If the only promise is the latest state, an owner can rebuild from an authoritative snapshot plus changes after its verified revision. Fence or mark the view stale during rebuild and check it before serving. This gives up proof of each intermediate transition and can cost a full reload. Audit needs every fact. The [Projection example](../../../examples/messaging/projection/) owes a continuation for every accepted revision, so it parks successors and recovers predecessors. Replacing either history with current state would hide missing work.

## Choose a recovery path

| Failure | Response |
| --- | --- |
| Transient outage with known rollback | Bounded retry, delayed NAK where applicable |
| Unknown COMMIT, PubAck or provider outcome | Reconcile under the original identity |
| Permanently invalid payload or ambiguous headers | Retain a complete copy in restricted quarantine |
| Unsupported version | Quarantine and check reader rollout |
| Conflicting reuse of an identity | Preserve both records and involve the producer |
| Missing predecessor | Park and recover the causal gap |
| Wrong permissions, missing stream or systemic failure | Stop or limit the affected path and repair infrastructure |
| River discarded or JetStream MaxDeliver | Transfer the outstanding obligation to a named recovery owner |

A surge in failures may be a deployment problem. [Zalando's incident report](https://engineering.zalando.com/posts/2026/12/fabric-event-streams.html) describes 26 minutes of gateway misrouting that produced 404 responses for valid messages. Treating them as poison diverted good traffic and amplified work. Alert on shared failure patterns separately from single malformed records.

## Retain the originals

**Producer.** Keep exhausted River rows with versioned arguments, original bytes, route, attempts and status. Use restricted inspection and a durable decision log. Avoid a second producer quarantine containing the same payload. Before retry, check status, business decision, any confirmed publication and any external outcome. [JobRetryTx](https://github.com/riverqueue/river/blob/v0.51.2/client.go#L1669-L1692) can record the operator decision and re-enable a job atomically. It can re-enable several terminal states and leaves running jobs untouched. Restrict its use to authorized cases and verify the returned result. A normal buyer request cannot initiate it.

**Consumer.** Capture enough data to recover after the broker copy expires. The [Audit schema and redrive journal](../../../examples/messaging/audit/migrations/) retain the following evidence.

```text
quarantine_id, logical_consumer
stream, stream_generation, stream_sequence, subject
original_headers, original_payload, payload_sha256
event_id (nullable), failure_class, failure_code
first_seen_at, last_seen_at, attempt_count, recovery_deadline (nullable)
resolution_state, redrive_id
```

Preserve original header spellings and repeated values when available. A malformed message may lack a usable ID. Identify the physical record independently using logical subscriber, source generation and sequence or a stable retained copy ID. Record a new operator-controlled generation when replacing a stream or recovering a divergent history. A sequence alone can point to a different message. Keep the [full multivalue header evidence](contracts.md#preserve-time-and-header-evidence) the transport exposed. Use the same generation for advisory resolution, coverage records and quarantine. An advisory whose generation cannot be established after a restore requires investigation before associating it with a new sequence.

For a permanent failure or a failed final attempt, store the complete copy, commit it, then send Term. Do not terminate on a failed or uncertain copy commit. An already committed copy makes another quarantine attempt safe. Restrict and encrypt stored content, keep sensitive payloads out of alerts and audit inspection, replay and disposal separately.

## The lost final delivery

Retain maximum-delivery [advisories](https://docs.nats.io/learn/monitoring/advisories-and-events) on a dedicated `JS_ADVISORIES` stream. The event names the consumer and stream sequence. Retrieve the actual body promptly. A saved pointer may outlive that body.

Consider `MaxDeliver=2`. The first handler fails. Kill the second before its transaction commits. Lose the advisory and successfully process later messages. The subscriber can now have zero pending, zero ACK pending and no Inbox, effect or quarantine for E, even while the Limits stream still holds E.

In NATS Server 2.15.4, [timeout processing](https://github.com/nats-io/nats-server/blob/v2.15.4/server/consumer.go#L6374-L6380) can invoke [hasMaxDeliveries](https://github.com/nats-io/nats-server/blob/v2.15.4/server/consumer.go#L2461-L2485) without another pull. It attempts a one-time advisory and removes the sequence from pending. [Advisory dispatch](https://github.com/nats-io/nats-server/blob/v2.15.4/server/consumer.go#L2037-L2054) may skip sending when there is no interest. Its [outgoing queue](https://github.com/nats-io/nats-server/blob/v2.15.4/server/stream.go#L8593-L8604) does not wait for advisory-stream persistence. [ConsumerInfo](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/consumer_config.go#L41-L65) exposes aggregates. An ACK floor or pending count cannot enumerate missing effects.

### Why AckFloor cannot bound the scan

Keep sequence 1 pending with a delayed NAK. Deliver sequence 2 to its limit, kill its last handler and lose the advisory. Removing 2 leaves 1 pending. [moveAckFloor](https://github.com/nats-io/nats-server/blob/v2.15.4/server/consumer.go#L4040-L4053) can leave the floor at zero, hiding 2 until 1 finishes. In the other direction a timed-out handler can still commit after the broker advances its floor. Treat AckFloor as a diagnostic. Check the whole retained interval up to a fixed LastSeq using the original subscription start and filter.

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

1. Run a subscription-owned command such as `audit/audit-reconcile` independently of the consumer and its restart loop. Schedule it externally for the fixture. Monitor the last completed pass, its duration, covered source generation and earliest unresolved deadline from outside the handler. Read broker data without holding an open database transaction. Use short transactions for durable observations and decisions. No cross-service SQL is needed.
2. Persist the agreed inclusive subscription start, filter and source generation at provisioning. Read FirstSeq and capture LastSeq at the beginning of each pass. Do not count pre-subscription messages as failures. Detect a generation change before reusing prior coverage.
3. For an advisory use exact `GetMsg(ctx, sequence)`. For a small filtered stream use [WithGetMsgSubject](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/jetstream_options.go#L127-L135). It finds the next matching sequence at or after the requested position. Advance from the returned sequence plus one and stop at the captured upper bound. Distinguish an exhausted range from a failed lookup.
4. For each eligible original, compare the committed Inbox content, durable pending gaps and quarantine records. A mismatched duplicate still needs its own evidence. Revisit recent messages that could still be active.
5. After the allowed processing interval, capture missing outcomes idempotently before expiry. Absence identifies unresolved work and does not prove that the broker exhausted deliveries. Recheck the Inbox when authorizing repair. A slow handler can still win.
6. On small histories repeat the whole retained scan. A largest-seen checkpoint can skip earlier unresolved messages. Introduce bounded ranges with explicit unresolved positions only if measured scan duration threatens retention.
7. Before declaring coverage, reread FirstSeq and the generation. If 100 expired between reading FirstSeq=100 and receiving 101, returning 101 or no match does not prove coverage of 100. Record any newly unverifiable interval. On a generation change abandon the pass and reconcile the histories. Never advance past unresolved work solely because a larger sequence was seen.
8. For an expired original, consult the producer's retained history through its owner. For an inaccessible source, mark the pass incomplete and retry within the capture deadline. A failed lookup is insufficient evidence of expiry. A scan of surviving broker records cannot discover a publication lost from every available copy.

## Unverified history

Keep durable coverage evidence per logical consumer, generation and filter. Record the subscription start and the boundary of the last completed pass together with outstanding positions still awaiting normal processing or capture. A maximum sequence alone is insufficient. A completed pass means every eligible position was accounted for, including any explicitly recorded uncertainty. It does not resolve those uncertainties.

Use `app.inbox_reconcile_gaps` or an equivalent owner record. Store logical consumer, stream, generation, filter, inclusive from/to sequences, detection time, reason, state, resolver, resolution time and note. Require positive ordered bounds. Make repeated observations idempotent and avoid losing earlier unresolved positions. Use a single interval for a lost range. If verified coverage ends at 100 and FirstSeq is 500, account for the unverified part of 101–499 excluding already proven decisions and pre-subscription history. The range is an upper bound on possible affected positions in a filtered stream. It cannot establish 399 lost effects.

Treat an exact expired advisory reference as a one-position case. A filtered read can also skip unrelated subjects. Never infer loss from a sequence jump alone. Keep source coverage gaps separate from missing business revisions. Alert on open count, oldest age and approaching expiry. Close only with proof from surviving records or an authorized, documented disposition of residual uncertainty. Reopening traffic cannot rely on an unexplained gap.

## Controlled redrive

Find the original, reconcile any existing effect, repair the cause and authorize a bounded set. Record actor, reason, old identity, scope, attempt budget and date. Allow one active recovery decision, retaining evidence across operator interruption. Run a canary, compare persisted outcomes and only then increase speed within spare capacity. Stop on recurrence, provider uncertainty or unresolved causal gaps. Forbid automatic replay of malformed envelopes and conflicting identities. Require producer investigation and explicit disposition. Never repair evidence in place.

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

1. **Admit.** Atomically claim an open case and save a unique attempt ID, actor, time, authorization and consumed budget before dispatch. A strict limit counts starts even after a crash. Retain the original reason, evidence and attempt history. Recover stale requests by reconciling that attempt first.
2. **Apply.** In one local transaction lock the case, require the same active attempt, enter the ordinary Inbox path, apply the local effect and required follow-up, and mark the case resolved with time and actor. A matching earlier decision permits closure without another effect. Require the conditional closure update to succeed or roll back. A mismatch keeps the case open.
3. **Known rollback.** In a separate short transaction record the sanitized failure and return to investigation only if that attempt still owns the open case. Do not increment the same attempt twice. A crash before this write leaves a visible started attempt.
4. **Unknown outcome.** On a lost COMMIT reply, read case, attempt, Inbox, effect and continuations on the authoritative store. Allow an earlier writer to settle or exclude it under the case lock. Record uncertainty conditionally without overwriting a committed closure. Never treat a single missing result as proof of rollback. If River has cleaned up a completed continuation, keep the attempt open and seek archived evidence. Record a conflict only when retained evidence contradicts the expected transition. Reconcile any provider action separately.
5. **Disposition.** A discard requires actor, timestamp, reason and an account of affected dependents. It cannot erase the original record or count as a successful application.

Replay the saved message through the normal validation, authorization, revision checks and Inbox of the affected logical subscriber. Preserve ID, route, attributes and original bytes. A public republish could wake unrelated successful consumers or be suppressed entirely by broker deduplication. [Monzo describes the same selective recovery concern](https://monzo.com/blog/how-we-built-a-queue-on-top-of-kafka). Count redrives across transport attempts to avoid a poison loop. Once an Inbox transaction commits a mail obligation in `app.mail_deliveries`, repeated event deliveries or Inbox redrives must acknowledge the existing receipt without resuming or resetting an uncertain or failed mail delivery; recover mail deliveries independently through [mail recovery](../../../internal/platform/mail/recover/README.md).

A business correction is a new, authorized fact linked to the old one. Never edit payload under its former ID. Verify a committed effect, a prior matching decision, confirmed compensation or authorized rejection before closing quarantine. Check dependent waiting work. If release of a blocked successor would be unsafe, keep that entity blocked.

## Restore independently backed-up stores

Use the [deployment owner's restore procedure](../../operations/restore.md). Restore each owner's business state with its replay records, River jobs and publication evidence, Inbox, effects, quarantines, pending gaps and recovery decisions as applicable. Preserve permissions, configuration, approved manifests and the decoders required by the recovered history. Use encrypted off-host backups. [PostgreSQL PITR](https://www.postgresql.org/docs/18/continuous-archiving.html) restores a cluster timeline. To recover one service on a shared server restore a copy in isolation and validate extraction. [JetStream recovery](https://docs.nats.io/learn/backup-recovery/disaster-recovery) has an independent history.

```mermaid
flowchart LR
    O[Orders at T1] --> R[Isolated reconciliation]
    J[JetStream at T2] --> R
    A[Audit at T3] --> R
    X[External provider history] --> R
    R --> D{Sufficient evidence?}
    D -->|Yes| F[Recover proven missing work]
    D -->|No| H[Fence disputed effects and escalate]
    F --> V[Check results and grants]
    V --> P[Resume traffic gradually]
```

| Restored difference | Risk and required action |
| --- | --- |
| Producer behind the stream | Events survived a lost decision. Reconcile with subscribers and journals before accepting another K |
| Stream behind the producer | Compare confirmed jobs with retained messages. Recover missing bytes from jobs or archive, republish using original IDs and check actual results |
| Consumer database behind broker progress | A durable cursor may skip lost effects. Open a recovery consumer at a verified earlier boundary under the same logical Inbox identity |
| Durable cursor behind Inbox | Keep the restored ledger, compare content and suppress repeats |
| Quarantine behind the source | Reconcile saved copies and the operator journal before reissuing work |
| Provider ahead of the local store | Fence external sends and resolve by the original provider reference |
| Histories cannot establish the truth | Record known or potential loss, preserve disputed evidence and require owner disposition |

Close affected admissions, suspend claims, redrives and outgoing effects, and exclude previous writers including delayed owners. Preserve surviving records. Restore in isolation, verify versions, grants, stream settings and reader support. Compare owner-produced exports of decisions, publications, receipts and provider outcomes. Rebuild disposable caches after discontinuity. Repair only proven gaps, list every remaining unknown and test a limited restart. Restore traffic with owner agreement after measuring loss and recovery time. A backup alone establishes neither RPO nor RTO.
