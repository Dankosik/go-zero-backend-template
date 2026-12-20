# Capacity, lifecycle and diagnosis

[Stage 4 guide](README.md) · [Recovery](recovery.md) · [Operator procedures](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/operations/README.md) · [ADR 006](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/006-observability.md)

## Size the promise before admitting work

The product has no measured messaging load or production SLO. Define these inputs per queue and per subscription. Keep time units consistent and measure under concurrent live and recovery traffic.

| Symbol | Measurement or owner decision |
| --- | --- |
| λ | New obligations per second |
| μ | Distinct useful obligations successfully completed per second |
| B | Current outstanding work |
| S | Measured stored bytes per record |
| O | Tolerable outage duration |
| D | Maximum detection delay |
| R | Time to diagnose, decide and repair |
| C | Time to drain accumulated work |
| H | Supported recovery and replay horizon |
| M | Margin for variability, uncertainty and operator action |

For a steady mix of comparable items, use the following estimates.

```text
backlog after full outage ≈ B₀ + λ × O
growth under degradation ≈ max(0, λ − μ) × duration
catch-up time C ≈ B / (μ − λ)      only if μ > λ
required μ ≥ λ + B / target_C
raw backlog bytes ≥ backlog after outage × S
```

Count completions and timely useful replies separately from attempts. If μ equals λ, there is no spare capacity to catch up. Measure the slowest queue or key, fairness to old items, retry amplification, latency distribution and performance of a neighboring service. For unequal work use measured work units. Repeat at failover capacity and during rolling surge.

Measure actual PostgreSQL growth from JSONB, base64, River columns, indexes, errors, attempts, completed jobs, receipts, pending work, Inbox, quarantine, WAL and dead tuples. Include maintenance and temporary recovery headroom. Measure JetStream headers, record overhead, replication, retained history and free space per node. Confirm bounds by stopping delivery, measuring growth, restoring service under new arrivals and watching oldest age fall. Recalculate before promising a longer outage.

## Retention is an end-to-end constraint

| Data | Keep until |
| --- | --- |
| Outstanding River work | Confirmed resolution or accountable disposition |
| Completed publication jobs | Broker repair no longer needs those original bytes, or a verified archive covers that period |
| Stream history | Beyond supported lag, detection, repair and catch-up, with margin |
| Quarantine and parked gaps | Evidence of closure and the applicable deletion policy |
| Inbox | Later than every supported delayed, replayed, restored or operator-issued duplicate |
| Request decisions | Beyond allowed client retry and outcome recovery, including skew and retries through intermediaries |
| Old decoders | All dependent jobs, events, recovery copies and permitted restored histories are retired |

Sequential delays add. A job may wait through a producer outage, a stream backlog, quarantine and then a manual replay. Taking only the maximum of individual intervals would permit forgetting the receipt too soon. Define the allowed end-to-end horizon before choosing TTLs. Route older or disputed histories to reconciliation. Reopen ADR 005 when completed River retention cannot protect an accepted broker loss.

For final-attempt recovery require this conservative bound.

```text
normal processing grace + reconciliation outage + scan interval
+ worst scan duration + capture time + M < actual available history
```

Include detection and repair before capture wherever those can stall the scan. Estimate remaining retention for the oldest unverified message, not just nominal MaxAge. DiscardNew protects against replacement at capacity but cannot stop age expiry. Alert before either store loses the margin needed to recover. Verify alarms even when the primary handler is down.

## Bound concurrency through every shared resource

```text
Σ across processes [(replicas + surge) × (pool maximum + dedicated sessions)]
    + migration sessions + operator reserve ≤ usable PostgreSQL connections
```

Budget across all databases sharing a server. [riverpgxv5 Listener.Connect](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/river_pgx_v5_driver.go#L1179-L1218) hijacks a pooled connection. It still occupies a backend after leaving pool accounting. Measure dedicated sessions and reconnect overlap directly.

Use one pool per process, database role and purpose. Reserve capacity for completion, maintenance, readiness and diagnosis. Bound transactions, batch bytes and prefetch. A network publish holds no open SQL transaction, so relay concurrency need not equal pool size. Align total MaxAckPending on each durable with usable consumer slots and database capacity. Ensure old and new replicas fit simultaneously.

Separate queues still compete for CPU, WAL, disk and network. Protect local replay by limiting volatile peer concurrency and new work. Measure successful, timely neighbor replies when a queue is stalled and when it recovers. See the [Bulkhead analysis](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/bulkhead.md).

| Pressure | Action |
| --- | --- |
| Normal | Admit within measured limits and monitor oldest age |
| Shrinking headroom | Page the owner, throttle background recovery and lower priority traffic, reduce new obligations |
| Unsafe capacity | Refuse new obligations before commit, preserve replay and repair where the store permits |
| Recovery | Resume gradually, limit redrive to spare capacity, step back if waits or oldest age rise |

Approximate free-space signals seen by several replicas cannot enforce a strict shared quota. Begin with margin and bounded admission. If a hard count becomes contractual, acquire and release capacity atomically in PostgreSQL under the same business boundary. Add that coordination only for a demonstrated need.

### Decide when to reopen

Sample actual free storage, growth rate, WAL, queue age and bytes, unresolved count, useful drain rate and probe freshness outside the request path. Use separate close and reopen thresholds with hysteresis. Derive them from measured growth during detection and intervention plus room for concurrent commits and recovery. Preserve replay on the local read path. When capacity is unsafe, refuse new obligations before the mutation, with a bounded retry suggestion when justified.

A stale probe must raise an alert. Only use its last estimate while a conservative bound on subsequent growth still leaves the recovery reserve. If safe headroom cannot be established, suspend new obligations and retain the repair path. Restore admission gradually after fresh independent signals show headroom and the backlog can drain. Exercise both overload and reopening.

[pg_total_relation_size](https://www.postgresql.org/docs/18/functions-admin.html) can help diagnose table, index and TOAST growth. It misses WAL, sibling databases and filesystem headroom. [Ordinary vacuum](https://www.postgresql.org/docs/18/routine-vacuuming.html) often makes space reusable without returning it to the OS. An empty queue could remain blocked forever by a table-size threshold. Avoid per-request counts. Measure the oldest unresolved publication query on populated data before indexing. Distinguish unresolved cancellations and discarded work from approved dispositions, and future scheduled work from overdue tasks.

### Exercise the Orders pressure policy

The [Orders fixture](../../../tests/adoption/testdata/messaging/services/orders/internal/pressure/gate.go) bounds concurrent misses by the smaller of the HTTP and application pool limits, leaving one slot when possible. A saved replay bypasses this gate. A refused miss returns `503 dependency_unavailable` before Catalog. Orders checks capacity again inside the transaction before the first insert. In-flight commits still need budget.

Set `ORDERS_PRESSURE_CONFIG` to a trusted local JSON file to enable storage-aware admission. Omitting it leaves only the concurrency limit. This policy belongs to the disposable owner. Products choose limits from measured write amplification, outage tolerance, recovery throughput and connection budgets.

| Input | Meaning |
| --- | --- |
| `ProbeFile` | Atomically replace this JSON file with `ObservedAt` (UTC timestamp at measurement start), `FreeBytes` (least available across data and WAL filesystems) and `WALBytes` (actual retained WAL). Use a separate storage observer with access to those filesystems. Keep its credentials outside Orders. |
| `StatusFile` | Optional per-replica diagnostics. Watch both timestamps, `Reason`, `Rejected`, `ProbeErrors`, slots, sessions, pending work, oldest age and completed obligations. A failed diagnostics write does not participate in the business transaction. |
| `IntervalMS`, `FreshMS`, `MaxAgeMS` | Delay after each bounded SQL scan, maximum age of either sample, oldest publication or overdue local work limit. Count future local jobs separately. A disposed publication exits the backlog. A discarded or cancelled obligation without disposition stays visible. |
| `Replicas`, `OtherConnections`, `ReserveConnections` | Include both API revisions during rollout. Each process budgets its pool plus one sampler. Include all other pools, dedicated worker listeners, surge, migration sessions and sibling databases in the second number. Preserve an operator reserve. Compare the projection and observed sessions against usable slots. |
| `ReserveBytes`, `MarginBytes`, `MaxWALBytes`, `WALMarginBytes` | Protect recovery space. Set separate filesystem and WAL margins to cover growth through detection, concurrent commits and intervention. Close when free space above the reserve or remaining WAL budget falls to its margin, or when observed WAL growth or disk loss reaches the corresponding limit. |
| `CloseBacklog`, `ReopenBacklog` | Close at the first count. Keep the second lower. Resume only with new storage evidence after closure, twice the space margin, low growth, age within half the limit and an empty or demonstrably draining publication queue. Ramp up by one slot per healthy scan. Bound starts between scans and step back to one under pressure. |

Run [TestMessagingPressure](../../../tests/e2e/pressure_test.go) from committed inputs with Docker, the generation tools, `nats` and `nats-server` available.

```sh
PATH="$PWD/.tools/bin:$PATH" go test -tags=messaging -count=1 -v -run '^TestMessagingPressure$' ./tests/e2e
```

The two-replica rehearsal stops reporting capacity, advances WAL separately and exercises a full stream before restoring the original limit. The four-item backlog exercises two batches of the fixture's two-worker relay. The test samples at most four times a second and allows at least twice the measured filesystem probe time between scans. It sets the WAL margin to one actual segment. Other containers can consume multiple segments' worth of storage between scans, so the rehearsal reserves a quarter of initially available space with a further sixteenth as filesystem margin. Inspect saved replies, neighbor responses, confirmed identities, drain rates and allocated pages. A separate [Audit scan](recovery.md#reconcile-independently) checks that the subscriber still has work and time left to capture it after Orders drains.

These small disposable observations establish the transitions only. Recheck under representative sustained traffic, retained history, failover and operator response times before setting deployment thresholds.

## Deadlines and readiness

| Path | Budget |
| --- | --- |
| HTTP | Include body read, authorization, replay, Catalog, acquire, work, COMMIT and response. Skip calls with no budget left |
| Catalog | Earlier of peer cap and remaining parent deadline less persistence and reply reserves |
| River | Decode and validate, then publish within JobTimeout less the completion reserve |
| Rescue | Above maximum legitimate effective execution plus margin |
| Consumer | Include batch waiting, validation, acquire, transaction, COMMIT and ACK in effective AckWait or make bounded progress |
| Shutdown | Termination grace must cover withdrawal, stop, drain, cancellation, joins, flush and closure |

Keep the [existing call budget](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/internal/platform/peer/client.go) as a starting point. A request cancellation ends that wait. It cannot revoke a committed obligation. Use a fresh bounded context for each asynchronous attempt and for rollback cleanup.

| Command | Required resources | Readiness |
| --- | --- | --- |
| Solo | None | Local serving path |
| Orders API | PostgreSQL, authorization, Catalog only on misses | Local serving schema and trusted authorization. Report degraded new writes separately |
| Orders relay | PostgreSQL and JetStream | Running worker, usable publisher and expected stream |
| Audit | Its database and JetStream | Serving schema, provisioned durable and progressing pull loop |
| Local jobs | Owner database | Healthy executor with scheduling and rescue progress |
| Recovery | Required sources for the scan | Can read and persist verifiable recovery evidence |

A single HTTP readiness bit cannot express partial operation availability. Keep replay routable and apply new-work restrictions inside the service. A worker must actually stop fetching when it cannot honor work. A healthy admin listener alone proves little. Liveness observes process progress. An external outage alone should not restart the fleet.

## Startup and shutdown

Use go-zero conf, explicit ServiceContext constructors, logx, proc and existing REST or zrpc facilities. Validate selected resources only, register owners incrementally and unwind partial startup in reverse order. [The local service configuration](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/internal/platform/local/config.go) sets a four-second wait. Qualify the actual worker budget with [go-zero proc](https://github.com/zeromicro/go-zero/blob/v1.11.0/core/proc/shutdown.go). Preserve the tested single-server drain and avoid an independent shutdown of the underlying REST server.

```mermaid
flowchart TD
    S[SIGTERM] --> R[Withdraw readiness]
    R --> A[Close admission and register active work atomically]
    A --> F[Stop River fetch and JetStream pulls]
    F --> W[Join admitted work within deadline]
    W --> B{Finished within budget?}
    B -->|Yes| C[COMMIT, ACK and completion settled]
    B -->|No| X[Request cooperative cancellation]
    X --> H[Keep unfinished obligations recoverable]
    H --> J{Executors stopped?}
    J -->|Yes| N[Drain NATS and await actual closure]
    J -->|No| K[Forced process termination]
    C --> N
    N --> O[Bounded telemetry flush]
    O --> P[Close PostgreSQL pool]
    P --> E[Exit]
```

Coordinate in-flight registration with closing admission. Do not rely on propagation of readiness or parallel shutdown callbacks to order dependencies. Use a soft River Stop with a deadline, escalate to StopAndCancel as needed and observe actual termination before releasing shared clients. A [Stop timeout](https://github.com/riverqueue/river/blob/v0.51.2/client.go#L1286-L1400) bounds the caller's wait. A still-running worker may continue to use dependencies. After forced termination recover through transactions, rescue, redelivery and stable business identities. Exercise early signals and multi-replica rollout under load.

### Buffered callbacks and connection closure

1. Use the existing go-zero wrap-up hook for a nonblocking transition. Retain the [foundation's default WrapUpTime](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/foundation.md#signals-and-recovery). Check that the process wait covers active work and teardown and expires before the supervisor grace period. Set the budget per command from measurements.
2. Close admission and register a callback as active through the same synchronization point. A separate draining flag read followed by a later registration permits a handler to start after the join. Keep shutdown listeners from closing NATS or the pool while registered work can still commit.
3. For the first durable pull profile stop fetching, let already admitted handlers finish and leave unadmitted deliveries unacknowledged for recovery. [ConsumeContext.Stop](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/pull.go#L55-L72) discards the client buffer. If using Drain instead, buffered callbacks still run and must pass the same admission check. A later [Stop cannot reliably undo Drain](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/pull.go#L827-L855). A buffered delivery may already be on its final attempt. Include it in [independent reconciliation](recovery.md#reconcile-independently).
4. Join consumer closure, admitted tasks, any active scan and River shutdown while dependencies remain usable. Signal cancellation on deadline, preserving unfinished work. A separate reconciliation process has its own lifecycle. Observe the actual [connection drain completion](https://github.com/nats-io/nats.go/blob/v1.56.0/nats.go#L6672-L6700) with a bounded wait. An immediate Close after Drain can interrupt the asynchronous drain. Use forced closure only on an explicit teardown failure or exhausted budget and record the uncertain result.
5. Close remaining clients and flush diagnostics in dependency order. A supervisor kill must leave the next process enough evidence to recover. Exercise a signal before registration, during a callback, with a full buffer and on the last delivery.

## Minimum signals and data protection

Expose bounded categories by service, queue, logical subscriber, kind and outcome. Do not turn buyer keys, event IDs, order IDs, arbitrary subjects or exception strings into metric labels.

| Question | Proposed metrics and evidence |
| --- | --- |
| Are obligations admitted and published? | Accepted operations, enqueue results, `messaging_publish_attempts_total`, `messaging_publish_confirmed_total`, `messaging_publish_oldest_unresolved_seconds` and last valid PubAck |
| Are workers recovering? | Leader presence, scheduler progress, running duration, `messaging_job_rescued_total`, `messaging_job_exhausted_total`, `messaging_job_overdue_seconds` and unresolved cancelled age |
| Is the subscriber making progress? | Pending, ACK pending, redelivery, oldest unapplied age, `messaging_inbox_applied_total`, `messaging_inbox_duplicates_total`, `messaging_inbox_conflicts_total` and revision gaps |
| Will recovery finish in time? | `messaging_quarantine_open`, `messaging_quarantine_oldest_seconds`, `messaging_reconciliation_last_success_timestamp`, `messaging_reconciliation_missing_total`, open history gap count, age of the oldest gap, unresolved redrives and time to expiry |
| Is there headroom? | Free bytes, growth rate, probe errors and sample age, pool wait and cancellation, active backends, disk, WAL, blocked SQL, rejected admissions and useful completion rate |

A crash after commit can lose a metric update. Inspect actual owner records, retained messages and reconciliation results. Alert on stalled progress even when a queue appears empty. Exercise alert delivery and resolution.

On the first attempt correlate HTTP → PostgreSQL → enqueue → relay → JetStream → Inbox with a validated trusted traceparent carried separately. Strip untrusted trace state and baggage. Start new bounded roots linked to prior work for retries, redelivery, redrive, fan-in and delayed jobs. Use one pipeline per signal and avoid duplicate River spans. The [observability profile](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/technology.md#observability) remains optional. Collector or dashboard availability cannot decide a commit.

Set access, encryption, retention and deletion policies for job arguments and errors, saved responses, stream records, Inbox, quarantine, backups and operator output. Return classified safe errors because River persists attempt errors. Test library logs, panics, malformed inputs, unknown routes, overload, RPC and exporter outages with markers. Exclude bodies, credentials, raw keys, SQL parameters, uncontrolled subjects and raw driver errors from logs, traces, public failures and uploaded evidence. Inspect output before collection. Keep export blocked until the known 404 exposure and other signal paths pass.
