# Capacity, lifecycle and diagnosis

[Messaging guide](README.md) · [Recovery](recovery.md) · [Diagnostics](../../operations/diagnostics.md) · [ADR 006](../../decisions/006-observability.md)

## Size the promise before admitting work

Measure inputs per queue and subscription in consistent time units under concurrent live and recovery load:

| Symbol | Meaning | Symbol | Meaning |
| --- | --- | --- | --- |
| `λ` | New obligations / s | `D` | Max detection delay |
| `μ` | Distinct useful completions / s | `R` | Diagnose, decide, repair time |
| `B` | Current outstanding work | `C` | Backlog catch-up time |
| `S` | Measured stored bytes / record | `H` | Recovery & replay horizon |
| `O` | Tolerable outage duration | `M` | Variability & operator margin |

```text
backlog after full outage ≈ B₀ + λ × O
growth under degradation ≈ max(0, λ − μ) × duration
catch-up time C ≈ B / (μ − λ)      only if μ > λ
required μ ≥ λ + B / target_C
raw backlog bytes ≥ backlog after outage × S
```

Separate distinct useful completions from attempts (`μ = λ` leaves zero catch-up spare). Measure slowest queue/key, fairness, retry amplification, latency, neighbor replies, unequal work units, failover capacity, and rolling surge. Measure real PG growth (JSONB, base64, River cols/indexes/errors/attempts/completed, receipts, pending, Inbox, quarantine, WAL, dead tuples, maintenance/recovery headroom) and JetStream headers, replication, retained history, and node free space. Confirm empirically by halting delivery, measuring growth, restoring under arrivals, and watching oldest age fall.

## Retention is an end-to-end constraint

| Data | Keep until |
| --- | --- |
| Outstanding River work | Confirmed resolution or accountable disposition |
| Completed publication jobs | Broker repair no longer needs original bytes (or verified archive covers it) |
| Stream history | Beyond lag, detection, repair, and catch-up + margin |
| Quarantine & parked gaps | Closure evidence & deletion policy |
| Inbox | Later than every delayed, replayed, restored, or operator-issued duplicate |
| Request decisions | Beyond allowed client retry & recovery window (incl. skew & intermediaries) |
| Old decoders | All dependent jobs, events, quarantine copies, and allowed restores retire |

**Sequential delays add** (producer outage + stream backlog + quarantine + manual replay)—taking max of intervals forgets receipts too soon. Reopen ADR 005 if completed River retention cannot cover broker loss. For final-attempt recovery require:

```text
normal processing grace + reconciliation outage + scan interval
+ worst scan duration + capture time + M < actual available history
```

Include pre-capture detection/repair stalls; compute remaining retention for the oldest unverified message, not nominal `MaxAge` (`DiscardNew` does not halt age expiry). Alert before margin shrinks even when the main handler is down.

## Connection budgets and pressure escalation

```text
Σ across processes [(replicas + surge) × (pool maximum + dedicated sessions)]
    + migration sessions + operator reserve ≤ usable PostgreSQL connections
```

Budget across all DBs sharing a server. [`riverpgxv5` `Listener.Connect` (`river_pgx_v5_driver.go#L1179-L1218`)](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/river_pgx_v5_driver.go#L1179-L1218) hijacks a pooled connection, occupying a backend outside pool accounting—measure dedicated sessions and reconnect overlap directly. Use one pool per process/role/purpose; reserve completion, maintenance, readiness, diagnostic slots; align total `MaxAckPending` with consumer slots & DB capacity (relay publish holds no SQL tx); fit old + new replicas during rollout. Separate queues share CPU, WAL, disk, and network; isolate replay from volatile peers ([Bulkhead](../../patterns/research/bulkhead.md)).

| Pressure | Action |
| --- | --- |
| Normal | Admit within limits; monitor oldest age |
| Shrinking headroom | Page owner, throttle recovery & low-priority load, reduce new obligations |
| Unsafe capacity | Refuse new obligations pre-commit; preserve replay & repair |
| Recovery | Ramp gradually, cap redrive to spare capacity, step back if waits/age rise |

Multi-replica probes cannot enforce a strict shared quota (use atomic PG quota accounting only if contractual). Sample storage, growth, WAL, queue age/bytes, unresolved counts, drain rate, and probe freshness outside request paths using hysteresis. Stale probes must alert and close new writes when conservative growth threatens reserve while preserving replay/repair. [`pg_total_relation_size`](https://www.postgresql.org/docs/18/functions-admin.html) misses WAL, sibling DBs, and filesystem headroom, and [ordinary vacuum](https://www.postgresql.org/docs/18/routine-vacuuming.html) retains allocated pages—table-size thresholds can deadlock an empty queue forever. Avoid per-request counts; benchmark oldest-unresolved queries before indexing; separate disposed jobs from unresolved cancelled/discarded ones, and future schedules from overdue work.

### Exercise the Orders pressure policy

[Orders pressure gate](../../../examples/messaging/orders/internal/pressure/gate.go) caps concurrent misses at `min(HTTP, app pool)` leaving 1 slot where possible, bypasses saved replays, returns `503 dependency_unavailable` pre-Catalog on refusal, and rechecks inside the tx pre-insert. Omitting `ORDERS_PRESSURE_CONFIG` leaves concurrency limiting only; pointing it at a trusted local JSON file enables storage-aware admission:

| JSON input | Purpose |
| --- | --- |
| `ProbeFile` | Atomically replaced JSON (`ObservedAt` UTC start, `FreeBytes` min across data/WAL fs, `WALBytes` retained WAL) from an external observer with separate creds |
| `StatusFile` | Optional per-replica diagnostics replaced atomically via [renameio](https://github.com/google/renameio) on local Unix fs (`Reason`, `Rejected`, `ProbeErrors`, timestamps, slots, sessions, pending, oldest age, completed; write failures stay outside tx) |
| `IntervalMS`, `FreshMS`, `MaxAgeMS` | Post-scan delay, max sample age, oldest pub or overdue local-work limit (future local jobs separate; disposed pubs exit backlog; undisposed cancelled/discarded stay visible) |
| `Replicas`, `OtherConnections`, `ReserveConnections` | Include both API revisions (pool + 1 sampler each), all other pools, worker listeners, surge, migrations, sibling DBs, and operator reserve |
| `ReserveBytes`, `MarginBytes`, `MaxWALBytes`, `WALMarginBytes` | Separate fs and WAL margins for detection, in-flight commits, intervention; close when headroom hits margin or observed WAL/disk loss reaches limit |
| `CloseBacklog`, `ReopenBacklog` | Close at first (`ReopenBacklog < CloseBacklog`); reopen only on fresh post-closure sample, `2×` margin, low growth, age `≤` half limit, empty/draining pub queue; ramp `+1` slot/healthy scan, step back to `1` under pressure |

Run [`TestMessagingPressure`](../../../tests/e2e/pressure_test.go) with Docker ([prerequisites](../../../tests/messaging.md)):

```sh
PATH="$PWD/.tools/bin:$PATH" go test -tags=integration -count=1 -v -run '^TestMessagingPressure$' ./tests/e2e
```

Rehearsal parameters (transitions only—remeasure under real load): 2 API replicas, stop probe, advance WAL separately, fill stream then restore; 4-item backlog (2 batches of 2-worker relay), `≤4` scans/s, `≥2×` measured fs probe delay, WAL margin = 1 segment, fs reserve = `1/4` initial free space + `1/16` margin; separate Audit scan verifies capture margin post-drain.

## Deadlines and readiness

| Path | Budget |
| --- | --- |
| HTTP | Body read, auth, replay, Catalog, acquire, SQL, `COMMIT`, reply (skip if 0 budget left) |
| Catalog | `min(peer cap, remaining parent deadline − persistence & reply reserves)` ([rpcclient](../../../internal/platform/peer/rpcclient/client.go)) |
| River | Decode, validate, publish inside `JobTimeout − completion reserve` |
| Rescue | Above max legitimate execution + margin |
| Consumer | Batch wait, validation, acquire, tx, `COMMIT`, ACK inside effective `AckWait` (or bounded `InProgress`) |
| Shutdown | Termination grace covers withdraw, stop, drain, cancel, joins, flush, close |

Request cancellation ends waits without revoking committed obligations; use fresh bounded contexts for async attempts and rollback cleanup.

| Command | Required resources | Readiness |
| --- | --- | --- |
| Standalone | None | Local serving path |
| Orders API | PG, auth, Catalog (misses only) | Serving schema + trusted auth; report degraded new writes separately |
| Orders relay | PG, JetStream | Running worker, usable publisher, expected stream |
| Audit | Audit DB, JetStream | Serving schema, provisioned durable, active pull loop |
| Local jobs | Owner DB | Healthy executor, scheduler, and rescue progress |
| Recovery | Scan sources | Can read and persist verifiable recovery evidence |

Keep replay routable during partial degradation and gate new writes internally; workers stop fetching when unable to honor work (admin listeners alone prove nothing; external outages must not restart the fleet).

## Startup and shutdown

Use go-zero `conf`, explicit `ServiceContext`, `logx`, `proc`, REST/gRPC servers; validate selected resources only and unwind partial startup in reverse. [Local runtime config](../../../internal/platform/runtime/config.go) sets a 4s wait; qualify budgets with [go-zero `proc`](https://github.com/zeromicro/go-zero/blob/v1.11.0/core/proc/shutdown.go) and [foundation `WrapUpTime`](../../decisions/foundation.md#signals-and-recovery), keeping single-server drain.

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

Escalate River soft `Stop` to `StopAndCancel` before closing clients ([`client.go#L1286-L1400`](https://github.com/riverqueue/river/blob/v0.51.2/client.go#L1286-L1400) bounds caller wait only).

1. Use go-zero wrap-up hook for nonblocking transition; size total budget below supervisor grace.
2. Close admission and register active callbacks through **one** sync point (separate draining flag races join); keep NATS/pool open while registered work can commit.
3. Stop pulls via [`ConsumeContext.Stop` (`pull.go#L55-L72`)](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/pull.go#L55-L72) (discards client buffer) so unadmitted deliveries recover—with `Drain`, buffered callbacks still hit the admission check and [later `Stop` cannot reliably undo `Drain` (`pull.go#L827-L855`)](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/pull.go#L827-L855). Cover buffered final-attempt deliveries via [reconciliation](recovery.md#reconcile-independently).
4. Join consumer, admitted tasks, scans, and River while deps stay open; cancel on deadline; await actual [NATS connection drain completion (`nats.go#L6672-L6700`)](https://github.com/nats-io/nats.go/blob/v1.56.0/nats.go#L6672-L6700) (immediate `Close` aborts async drain; log forced closure as uncertain).
5. Close remaining clients and flush diagnostics in dependency order; test signals pre-registration, mid-callback, full buffer, and final delivery.

## Retire a process

Retiring code never authorizes deleting product data. Verify live state under a write fence before removing the last worker/reader:

1. Stop all writers (incl. retries and follow-ups); record owner, version, candidate; keep workers, decoders, recovery tools, and creds live while draining.
2. Inspect [River backlog by queue/kind/state](../../../internal/platform/jobs/README.md#detect-and-repair-stalled-work) and verify [uncertain publications](../../../internal/platform/outbox/README.md#investigate-a-final-claim) against decisions and subscriber evidence.
3. Check pending/unacked counts on each durable and [reconcile](../../../internal/platform/inbox/reconcile/README.md#read-the-result) through last accepted sequence across generations (zero broker counters hide lost final attempts).
4. Inspect unresolved [quarantine and recovery decisions](recovery.md#controlled-redrive) in each subscriber DB (Audit schema):

```sql
SELECT logical_consumer, resolution_state, count(*)
FROM app.inbox_quarantine
WHERE resolution_state NOT IN ('resolved_redriven', 'resolved_discarded')
GROUP BY logical_consumer, resolution_state;

SELECT count(*) AS unfinished_attempts
FROM app.inbox_recovery WHERE finished_at IS NULL;
```

Ensure [retention and restore windows](#retention-is-an-end-to-end-constraint) have closed before retiring the last compatible reader. Keep applied SQL, decisions, and recovery history; remove commands, probes, grants, and credentials only after the last user is gone, then re-verify remaining commands and permissions.

## Minimum signals and data protection

Bound metric labels to service, queue, logical consumer, kind, and outcome—never buyer keys, event/order IDs, arbitrary subjects, or raw error strings. Use [Application diagnostics](../../operations/diagnostics.md) ([emitted metric map](../../operations/diagnostics.md#exact-otlp-to-prometheus-metric-map), [known telemetry gaps](../../operations/diagnostics.md#known-telemetry-gaps), [read-only SQL views](../../operations/diagnostics.md#least-privilege-read-only-sql-access)) for actual emitted metrics, LogsQL queries, and SQL views.

| Question | Required signals & invariants (DB, logs, metrics, broker) |
| --- | --- |
| Admitted & published? | Accepted ops, enqueue outcomes, publish attempts/confirmations, **oldest unresolved publication age**, last valid `PubAck` |
| Workers recovering? | Leader presence, scheduler progress, duration, rescued/exhausted counts, **oldest overdue local job age**, unresolved cancelled/discarded age |
| Subscriber progressing? | Pending & ACK pending, redeliveries, oldest unapplied age, applied/duplicate/conflict counts, parked revision gaps |
| Recovery within expiry? | Open quarantine count/oldest age, last completed reconciliation pass, captured missing count, **open unverified recovery ranges** & oldest gap age, **interrupted/unfinished redrive attempts**, margin to expiry |
| Safe headroom? | Free bytes, growth rate, **capacity probe errors & sample age**, pool wait/cancels, active backends, disk/WAL, blocked SQL, rejected admissions, useful completion rate |

Post-commit crashes can lose metric increments—inspect owner DBs, retained stream records, and reconciliation outputs directly, alert on stalled progress even when queues look empty, and test alert delivery/resolution.

* **Tracing:** First attempts carry a validated trusted `traceparent` separately across HTTP → PG → enqueue → relay → JetStream → Inbox (strip untrusted `tracestate`/baggage). Retries, redeliveries, redrives, fan-in, and delayed jobs start new bounded root spans linked to prior work. Keep one pipeline per signal, avoid duplicate River spans, and keep [observability](../../technology.md#observability) optional (collector outages never decide commits).
* **Data protection:** Govern access, encryption, retention, and deletion for job args/errors, saved replies, stream records, Inbox, quarantine, backups, and operator output. Return classified safe errors because River persists attempt errors. Exclude bodies, credentials, raw keys, SQL parameters, uncontrolled subjects, and raw driver errors from logs, traces, HTTP errors, and artifacts; test synthetic markers across library logs, panics, bad inputs, unknown routes, overload, RPC, and exporter outages, and verify the [404/405 route-template trace check](../../decisions/foundation.md#signals-and-recovery) through the live pipeline before enabling export.
