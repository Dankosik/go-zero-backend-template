# River jobs, delayed work and leadership

[Stage 4 guide](README.md) · [Database and roles](postgres.md) · [Recovery](recovery.md) · [Operations](operations.md)

## Local work with a deadline

Keep a disposable timer loop when a missed read can wait for the next run. Wait after completion to avoid overlapping calls. Each replica may run the loop. For a required action persist an operation identity, entity ID, expected revision, due time and relevant state. Insert the River job with `ScheduledAt` on the same pgx transaction as the decision.

```mermaid
sequenceDiagram
    participant A as API
    participant P as Service PostgreSQL
    participant W as River worker
    participant L as Maintenance leader
    A->>P: BEGIN
    A->>P: Save request and due time
    A->>P: InsertTx with ScheduledAt
    A->>P: COMMIT
    P-->>A: Success
    Note over A,W: Stop every process
    Note over P: Durable request and job remain
    Note over W,L: Restart after due time
    L->>P: Schedule eligible work
    W->>P: Claim job
    W->>P: BEGIN
    W->>P: Check business state, revision and deadline
    W->>P: Apply local effect
    W->>P: JobCompleteTx
    W->>P: COMMIT
    Note over P: Effect and completion saved
```

For an entirely local effect use [River JobCompleteTx](https://github.com/riverqueue/river/blob/v0.51.2/job_complete_tx.go) in the business transaction. Check the returned state and errors. Keep the domain's conditional update and stable operation identity even when using transactional completion. Only a confirmed commit permits reporting local success. Read the owner's result on ambiguity. A job completion flag cannot prove the outcome of an external call.

The due time defines eligibility. Actual execution can be late because of database availability, leader turnover, scheduling intervals, occupied workers, network delay and clock uncertainty. If early execution would violate the contract, check the deadline against the authoritative database clock at the mutation. Measure overdue age.

## Draft expiry

The [Orders expiry worker](../../../tests/adoption/testdata/messaging/services/orders/internal/expiryworker/) handles `DraftExpiryCheck`. Save `app.order_draft` and insert a scheduled job carrying the owner scope, draft ID and expected revision in the same transaction. The database row holds the deadline. Restart after that deadline with no NATS process, configuration or credentials. A draft can owe both expiry and publication. Count the two job kinds separately, with exactly one publication obligation per accepted fact.

The worker makes the following conditional change on the transaction used for JobCompleteTx. Here the example includes tenant scope. Use the same key shape as the owning table.

```sql
UPDATE app.order_draft
SET status = 'expired', revision = revision + 1
WHERE tenant_id = $1 AND draft_id = $2
  AND revision = $3 AND status = 'draft'
  AND expires_at <= now()
RETURNING revision;
```

A returned row proves the transition within this transaction. On zero rows inspect the authoritative state before completing. A terminal draft or a superseded revision with its successor scheduled makes this claim obsolete. An early claim must leave a durable wake-up covering the actual deadline. A missing row or unexplained missing successor needs reconciliation. Every change that advances the revision while expiry remains required must maintain that coverage in its own transaction. Do not silently drop expiry on an unrelated edit.

Pause a revision 4 claimant. Extend the deadline and schedule revision 5 atomically. Resume the old worker and prove no transition. After the new deadline the replacement must expire the draft once. Repeat with cancellation and with a lost completion reply. If expired drafts cannot be placed, the placement operation itself checks the authoritative deadline at its decision boundary, including the interval before the worker runs. Agree the relevant clock for that boundary. The short expiry transaction above uses transaction time.

## Cancellation and recurring obligations

Suppose a worker claims revision 4 and the user extends a deadline at revision 5. The old worker can resume after the extension. Apply the mutation only when state, revision and deadline still authorize it. Reconcile a stale claim as a safe no-op or a new schedule according to the service contract. Do not silently refresh the user's precondition.

Persist the cancellation decision first and use `JobCancelTx` in that transaction when appropriate. Cancellation cannot recall work that has already reached its destination. A confirmed effect may need compensation. Prohibit routine cancellation of required publications. Retain cancelled obligations until explicit disposition.

For a required result on every business day, define an identity such as `(daily_report, business_date, tenant)`. Preserve completed periods and compare them to due periods after downtime. Decide time zone, skipped and repeated DST hours, whether periods may be combined and which depend on prior results. A periodic River job can trigger this reconciliation. A latest-success timestamp can hide holes. Replay missing periods within spare capacity.

## States and retention

```mermaid
stateDiagram-v2
    [*] --> Uncommitted: InsertTx
    Uncommitted --> Absent: Rollback
    Uncommitted --> Available: COMMIT
    Uncommitted --> Scheduled: COMMIT with due time
    Scheduled --> Available: Due
    Available --> Running: Claim
    Running --> Completed: Local commit or confirmed PubAck
    Running --> Retryable: Transient or uncertain failure
    Retryable --> Available: Next attempt
    Running --> Running: Worker dies
    Running --> Retryable: Rescue with attempts left
    Running --> Discarded: Attempts exhausted
    Running --> Cancelled: Cancellation recorded
    Discarded --> Review: Owner investigates
    Cancelled --> Review: Check obligation
    Review --> Available: Authorized retry
    Review --> Disposed: Recorded decision
```

Uncommitted, Absent, Review and Disposed describe protocol or operator outcomes. Keep the native [River state machine](https://github.com/riverqueue/river/blob/v0.51.2/docs/state_machine.md).

| Configuration | Starting policy |
| --- | --- |
| Queues and concurrency | Separate `publish` and ordinary work, for example `default`. Bound MaxWorkers per queue |
| Time | Finite effective JobTimeout for each kind. Set RescueStuckJobsAfter above the longest legitimate execution with margin |
| Attempts | Finite MaxAttempts and bounded jittered backoff sized from outage and repair objectives |
| CompletedJobRetentionPeriod | Cover the agreed broker recovery and delayed replay window |
| CancelledJobRetentionPeriod and DiscardedJobRetentionPeriod | Set each to the literal duration `-1` on every eligible leader |
| Cleanup | Keep all unresolved obligations. Record authorization, outcome and dependent repairs before deletion |

Zero selects defaults in [River Config](https://github.com/riverqueue/river/blob/v0.51.2/client.go#L115-L137). Cancelled and completed jobs otherwise expire after a day and discarded jobs after seven days in the selected version. [JobCleaner](https://github.com/riverqueue/river/blob/v0.51.2/internal/maintenance/job_cleaner.go#L210-L233) checks each category independently. These defaults would silently erase unresolved obligations in a long outage. Bound storage through admission and resolution. A separate archive becomes necessary if completed history cannot cover promised repair.

## Bound postponement

For publication use normal bounded retries. Use `ScheduledAt` for the initial known delay. [River 0.51.2's snooze path](https://github.com/riverqueue/river/blob/v0.51.2/internal/jobexecutor/job_executor.go#L425-L456) increments a metadata counter and reduces the attempt by one. Repeated `JobSnooze` calls can outlive MaxAttempts. A kind that genuinely needs postponement must bound both its count and elapsed age from the original obligation across restarts. On either limit stop deferring and expose the unresolved job to its owner. Do not reset the clock on each delivery or implement a generic wrapper before a real caller needs it.

## Three failures to reproduce

**The last claim can precede any execution.** [The fetch SQL](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/internal/dbsqlc/river_job.sql#L203-L241) increments attempts at claim time. With MaxAttempts equal to one, kill the claimant before Work. Rescue can mark the job discarded with no effect at all. Repeat after external success but before completion. The same final state now hides a possible success. Resolve by stable operation identity before a manual retry.

**A disabled timeout can strand a running job.** [The rescuer](https://github.com/riverqueue/river/blob/v0.51.2/internal/maintenance/job_rescuer.go#L338-L376) ignores a known, decodable job whose effective timeout is negative. Use finite timeouts. Split excessive work into restartable steps with durable progress.

**A partial leader can discard another queue's job.** Deploy an old worker knowing A and a new one knowing A and B. Kill the worker during B. Elect the old leader. The same rescuer discards an unknown kind even if attempts remain. [FetchOnlyKnownKinds](https://github.com/riverqueue/river/blob/v0.51.2/client.go#L156-L167) controls fetching and leaves schema-wide maintenance exposed.

## Add a job kind

The [Orders commands](../../../tests/adoption/testdata/messaging/services/orders/cmd/) share a database. Both can lead maintenance. Each fetches just one queue.

| Command | Executes with `jobs.Register` | Knows through `jobs.RegisterMaintenance` |
| --- | --- | --- |
| `orders-jobs` | Draft expiry on `default` | Publication arguments |
| `orders-worker` | Publication on `publish` | Expiry arguments |

1. Define the argument type and handler in the owning service. Keep decoders for versions and aliases that can still appear in scheduled, retryable, exhausted or restored work.
2. Update the owner's registry in Go. Register a real handler on every process that fetches that queue. Register the argument type for maintenance on the other leaders. A maintenance registration provides no executor. Keep broker access in the relay.
3. Use the same [retention, rescue and retry policy](../../../internal/platform/jobs/client.go) on all leader candidates. Replace incompatible leaders and executors before enabling the writer. The startup check refuses a kind already present in PostgreSQL that the registry does not know. It cannot protect a running old leader from future inserts.
4. Run [TestWorkerRecovery](../../../tests/adoption/worker_recovery_test.go) and [the expiry cases](../../../tests/adoption/testdata/messaging/services/orders/internal/expiryworker/recovery_test.go). Check that expiry can proceed while the broker is down, interrupted work survives leader replacement and the original publication reaches its destination after recovery. Artificially aging a claim tests rescue behavior only. Measure actual recovery latency separately.

Roll back only while the previous processes understand all outstanding kinds. Otherwise fence new writers and keep compatible workers running until the obligations are resolved.
