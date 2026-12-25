# Messaging design and implementation guide

Choose durable local jobs, transactional publication, independent subscriptions, or a combination. [Example services](../../../examples/messaging/) call [platform packages](../../../internal/platform/) directly; shop data, test identities, and barriers stay in fixtures. Products can [own the full library or selected packages](../../decisions/003-distribution.md). A standalone API must still build, test, and run without database or broker credentials.

**First run & status.** Start with [local checks](../../../tests/messaging.md), then verify [worker grants and River migrations](jobs.md#postgresql-ownership-and-river-schema-release), [brokerless draft expiry](jobs.md#draft-expiry), and the [process rehearsal](../../../tests/e2e/README.md). **Promotion remains on hold:** [qualification](qualification.md) records dated observations; [release approval](../../../tests/messaging-release.md) lists deployment-owner evidence still owed. References: [roadmap](../../roadmap.md), [ownership rules](../README.md), [technology register](../../technology.md), [source adoption](../../development/README.md#use-a-pattern-in-a-product), [decision index](../../decisions/README.md) ([ADR 005](../../decisions/005-delivery-profile.md) supersedes ADR 002).

## Reading map

| Topic | Document |
| --- | --- |
| HTTP idempotency, event identities, binary wire format, gaps, mixed releases | [Contracts and HTTP outcomes](contracts.md) |
| E2E transaction flow, relay publish, JetStream stream/ACLs, Inbox, external effects | [Relay, JetStream and Inbox](delivery.md) |
| Delayed jobs, River invariants, adding kinds, PostgreSQL bootstrap & role grants | [River jobs and PostgreSQL release](jobs.md) |
| Failure taxonomy, quarantine, lost final delivery, reconciliation, redrive, restore | [Quarantine, reconciliation and recovery](recovery.md) |
| Capacity math, retention, connection/pressure bounds, drain, retirement, signals | [Operations and lifecycle](operations.md) |
| Evidence tiers, dated run, retired tests, 13-step barriers, MPL 2.0, handoff | [Qualification and deployment handoff](qualification.md) |

## One local promise at a time

Orders commits draft, saved reply, and publication job in one PostgreSQL transaction; a separate relay publishes later. Subscribers commit Inbox receipt and local effect before ACK. Durable local timers use River without NATS; safe HTTP replay uses [Idempotency](../../../internal/platform/idempotency/) + PostgreSQL.

| Need | Mechanism | Resources |
| --- | --- | --- |
| Harmless periodic read, missed ticks acceptable | Service loop with post-completion timer | Process only |
| Durable local task or delay | River on owner DB ([Jobs](jobs.md)) | PostgreSQL |
| Required event | River `InsertTx`, dedicated publish queue, separate relay ([Delivery](delivery.md)) | API: PostgreSQL; relay: + JetStream |
| Independent local reaction | Durable pull consumer + transactional Inbox ([Delivery](delivery.md)) | JetStream + subscriber PostgreSQL |
| Mandatory follow-up | `InsertTx` in effect transaction | Add River (+ relay for events) to owner |

```mermaid
flowchart LR
    Client[Client] --> API
    subgraph Orders["Orders service"]
        API["orders/orders · REST"]
        Relay["orders/orders-worker · relay"]
        Jobs["orders/orders-jobs · local expiry"]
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
    API -->|New intent only| Catalog[Catalog gRPC]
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
    Standalone[Standalone API]
```

A shared local PostgreSQL server may host separate databases and roles. Services never import each other's code, read each other's tables, or run each other's migrations; each command owns its config and lifecycle.

## Guarantees and acceptance boundaries

Verify every claim over a fresh primary connection and test the next caller or delivery alongside durable rows. Notation: `K` = scoped request key, `E` = occurrence UUIDv7, `S` = logical subscription; a broker sequence belongs to one stream generation.

| Promise / transition | Mechanism & breaking condition | Owner & falsifying check |
| --- | --- | --- |
| Auth, parse `K`, compare intent (1 outcome / intent) | Scoped unique key + saved reply in mutation tx. Fails on lost history, scope drift, or post-retention replay | Orders. Deny revoked caller pre-body; repeat `K` varying 1 business field ([HTTP outcomes](contracts.md#http-outcomes-for-orders)) |
| Replay or check Catalog (API live during outage) | Local lookup before peers; refused offers leave `K` free. Fails on DB outage or closed admission | Orders. Stop Catalog, saturate new work, prove `201` replay on another replica with 0 peer calls; retry corrected offer |
| Claim `K`, mutate, enqueue (1 pub obligation / winner) | Single `pgx.Tx` + `InsertTx` (destination, attrs, bytes, `E`, optional expiry). Fails on 2nd write path or lost PG history | Orders. Race inserts, `SELECT` winner in next stmt, fail serialization & `InsertTx` separately, prove 1 winner |
| Return HTTP outcome (`201` = local commit only) | Saved receipt + classified commit outcome; lost `COMMIT` reply may hide success | Orders & client. Withhold `COMMIT` reply, reconcile `K`; contrast `500 outcome_unknown` vs proven pre-commit timeout; keep Notes mapping |
| Local delayed work (restart-safe, stale rejected) | Persisted deadline, recovering scheduler, conditional state/revision/DB-time check, `JobCompleteTx`. Fails on lost DB or obsolete transition | Job owner. Stop past deadline, extend/cancel across paused claim, switch leaders, test 0-execution final claim & retained exhaustion |
| Publish `E` & complete (retryable publication) | River retry/rescue, positive `PubAck` on bound destination, owner for exhausted jobs. Fails on unqualified leader, expired source, or capacity exhaustion | Relay. Stop broker, lose `PubAck`, kill post-`PubAck`, change default stream, retry inside/outside dedup, verify [stored bytes](contracts.md#stored-publication) |
| Pull & commit `(S, E)` (independent subs, ≤1 local effect) | `LimitsPolicy` stream, distinct durables, unique `(S, E)` Inbox + effect + required continuation in 1 tx. Fails on missing history, lost ledger, or 2 IDs/fact | Subscriber. Race duplicates, abort continuation, interrupt both sides of `COMMIT`; prove 1 mutation per `S` on recovery (0 if permanently unresolved) |
| ACK or withhold | Equal receipt permits re-ACK; conflict never overwrites effect | Subscriber. Alter raw `ce-time` alone vs exact repeat; lose ACK and verify redelivery & progress |
| Custody transfer (gaps & quarantine) | Parked revisions separate from Inbox; terminal refusal commits physical copy before `Term` even without `E` | Projection & Audit. Roll back quarantine before `Term`, reuse sequence in new generation, recover missing predecessor & apply successor once |
| Exhaust & reconcile (recoverable exhaustion) | Retained jobs, quarantine, independent scan to fixed `LastSeq`. Fails if capture misses expiry | Recovery cmd. Lose final advisory with stalled `AckFloor`, stop handler, rescan, advance `FirstSeq` mid-pass; verify coverage + fresh valid event |
| Authorize repair | Attempt admitted pre-dispatch; closes with matching effect; retried job keeps `E` | Operators. Race 2 approvals, kill post-admission & post-commit, reconcile attempt, prove stale writes cannot reopen |

**Non-promises:** No global exactly-once transaction across stores/providers; no global or automatic per-entity order, exact wall-clock execution, infinite retention, automatic convergence of independently restored stores, or rollback across incompatible writes. A timeout ends a wait only—callers still need outcome evidence.

| ADR | Local contract & counterexample | Deployment-owner evidence still owed |
| --- | --- | --- |
| [004](../../decisions/004-contracts.md) | [Binary profile](contracts.md), semantic replay, distinct IDs. Counterexample: drop supported schema or mutate retained args | Verify current readers on retained data; qualify external interop counterpart |
| [005](../../decisions/005-delivery-profile.md) | [Recovery](recovery.md), independent subs, finite retries. Counterexample: kill last claimant + lose final advisory | Measure retention, detection, scan, and repair bounds |
| [006](../../decisions/006-observability.md) & [foundation](../../decisions/foundation.md#signals-and-recovery) | [Capacity & shutdown](operations.md). Counterexample: lose probe, fill pull buffer, inject secret markers, stop export | Measure backlog age, WAL, overlap, completions, replay, drain; verify alert arrival/resolution |
| [007](../../decisions/007-release.md) | [Reader-first rollout](contracts.md#mixed-releases), [retained history](../../../tests/compatibility/messaging/README.md). Counterexample: read saved reply & recover after schema expansion | Verify real predecessor, source access, restore times, residual loss |
| [009](../../decisions/009-repository.md) | [Command boundaries](#check-the-command-boundary), [repo checks](../../../tests/README.md). Counterexample: import relay in producer; accept tick as durable completion | PR/main checks alone cannot authorize release |
| [011](../../decisions/011-postgres.md) | [Roles & migration admission](jobs.md#postgresql-ownership-and-river-schema-release). Counterexample: swap creds, drop login, interrupt DDL; keep worker-only Audit valid | Measure actual grants, PID, lock ownership, upgrades on fresh & populated DBs |

The [six release gates](../../../tests/messaging-release.md#six-adr-005-gates) are independent; local tests cannot approve owner retention, privacy, role trust, outage, capacity, or recovery targets.

## Check the command boundary

Separate producer wiring from relay startup: importing a relay pulls NATS into the binary even if disabled in config. Verify per-command dependencies via `go list -deps`, mounted config, credentials, and observed effects; keep [Data checks](../../../tests/data.md) independent.

| Target | Boundary |
| --- | --- |
| Standalone API | Runs without DB, queue, or broker settings |
| Producer API | Transactional enqueue only; no NATS, relay, or worker startup wiring |
| Local jobs worker | Runs own queues without broker access; registers retained kinds for maintenance |
| Plain subscriber & reconciliation | Worker login + broker access; River only if mandatory follow-up requires it |
| Serving commands | Migrator, DDL, and migration credentials stay in a separate release job |

Long-running workers need bounded shutdown and effect-observing probes (a tick proves nothing); reconciliation commands exit after a verified pass. Verify [worker grants](jobs.md#postgresql-ownership-and-river-schema-release) and [leadership rules](../../../internal/platform/jobs/README.md#leader-policy-and-rollout) before enabling writers. To add a component to an edited product, [port the fix and regression test](../../development/README.md#port-a-fix), add any [missing worker login](../../../internal/platform/postgres/README.md#select-and-add-a-worker), register executable queues and retained kinds, and run [database checks](../../../tests/messaging/database/) plus [TestWorkerRecovery](../../../examples/messaging/integration/worker_recovery_test.go).

## Dependencies

Verify each row before enabling the next writer or process (local jobs work without NATS; plain subscribers work without River).

| Change | Prerequisite & decisive evidence | Safe stopping point |
| --- | --- | --- |
| Contract & roles | Map `K` → ACK; provision Orders app/worker & worker-only Audit; deny missing roles, wrong targets, inherited rights | Keep existing app path; withhold worker creds |
| [Migrations & grants](jobs.md#postgresql-ownership-and-river-schema-release) | Admit history pre-River DDL; resume populated DB post-session loss; test `InsertTx` & maintenance grants | Preserve applied SQL; repair forward |
| [Local jobs](jobs.md) | PG-only: test extension, cancellation, leader turnover, lost final claimant | Close admission; drain with compatible workers |
| [Wire format](contracts.md) | Regenerate typed bindings; compare retained bytes/timestamps/headers; reject breaking changes | Revert unpublished changes; keep decoders while work can return |
| [JetStream access](delivery.md#deployment-owned-stream-and-access) | Verify stream, pull bounds, reply prefixes, ACL denials independently of producer | Stop send/receive; preserve stream history |
| [Draft & relay](delivery.md) | Enqueue with winner, replay without Catalog, retry original pub after lost `PubAck` | Stop writer; keep decoders/jobs; pause relay only within storage limits |
| [Inbox](delivery.md) | Worker login + durable sub; commit effect pre-ACK; quarantine invalid pre-`Term` | Stop pulling; retain ledger & stream |
| [Follow-up & recovery](recovery.md) | Commit continuation with effect; capture lost final delivery without advisory; reconcile redrives | Pause automated repair; keep evidence |
| [Process checks](../../../tests/messaging.md) | Multi-process tests: pressure, drain, creds, roles, durable rows | Withhold affected artifacts |
| [Retained work & release](qualification.md) | Current readers on stored work; owner verifies real predecessor, rollout, source access, failure domains, targets | Hold promotion; roll back only to compatible binary, else fence & repair forward |

## Alternatives and reversal conditions

| Choice | Benefit & cost | Reconsider when |
| --- | --- | --- |
| River job as Outbox | Atomic enqueue + scheduling/rescue; relies on schema-wide maintenance & bounded PG history | Dedicated archival, sequencing, narrower grants, or longer retention needed |
| Separate PG Outbox | Direct control of history/sequencing; own leasing, fairness, cleanup, repair | Those controls become mandatory |
| Watermill Forwarder | Multi-transport SQL forwarder; earlier open tx blocked tested reader | Multiple transports justify it |
| CDC (Debezium) | Independent WAL reader; operate slots, WAL retention, offsets, sink recovery | Existing CDC platform or measured replay workload justifies it |
| PostgreSQL only | Minimal infra for local tasks; independent subscribers must build progress/retention | No independent subscribers |
| Direct send / JetStream alone | Simple for expendable notices; crash splits DB commit from publish | Loss is acceptable |
| RabbitMQ quorum queues | Routing + DLQ with different replay semantics | AMQP requirements dominate |
| Kafka | Partition ordering + long retention; operate partitions & cluster | Measured throughput/replay + team expertise justify it |
| Temporal | Durable orchestration + waits; adds workflow versioning & service plane | Long coordinated workflows need central owner |
| Unlimited `MaxDeliver` | Avoids finite last delivery; still needs poison & expiry handling | ADR 005 finite-retry decision reopened |

Compare the [Outbox study](../../patterns/research/transactional-outbox.md) with [Zalando's replication-slot / runaway-WAL report](https://engineering.zalando.com/posts/2025/12/contributing-to-debezium.html). The [incident.io postmortem](https://incident.io/blog/intermittent-downtime) shows a crashing event handler taking down shared web traffic; best-effort purge fit their load, whereas required publications here must stay recoverable.

### Rejected approaches

| Proposal | Reachable failure / cost | Decision |
| --- | --- | --- |
| Scan only through `AckFloor` or pending | Delayed NAK pins `AckFloor` while later exhausted seq leaves pending; timed-out handler can still commit | [Scan to fixed `LastSeq`](recovery.md#why-ackfloor-cannot-bound-the-scan) independently; revisit active work |
| Infer exhaustion from missing Inbox or loss from seq gap | Handler may still own tx, unrelated subject may occupy seq, or expiry may race read | Keep uncertainty explicit; verify start, generation, filter, retention |
| Key quarantine only by stream + sequence | Recreated stream reuses sequence for another event | Include `stream_generation` + `logical_consumer`; keep business key stable |
| Count failed redrive post-rollback, or mark unknown `COMMIT` failed | Crash loses count; late write overwrites committed closure | Admit attempt first; update conditionally after proven rollback; reconcile unknown |
| Separate lock connection and River DDL connection | Lost lock session frees lock during DDL ([ADR 011](../../decisions/011-postgres.md)) | Qualify [single executing session](jobs.md#postgresql-ownership-and-river-schema-release); pool max=1 alone is insufficient |
| Deny all API `UPDATE` & grant `river_job_notify()` | `InsertTx` uses `DO UPDATE SET kind`; River 004 drops `river_job_notify()` | Test actual `InsertTx` SQL & final routines with negative controls |
| Force every process onto full messaging stack | Local workers pull NATS; plain subscribers inherit River MPL duties | Enforce [command boundaries](#check-the-command-boundary) |
| Gate admission on table size alone & reopen on probe error | WAL/sibling DBs fill disk; vacuum retains allocated pages after drain | Gate on measured headroom + fresh evidence |
| Read draining flag once, `Drain`, immediate `Close` | Callback races join; buffered callbacks keep running; NATS drain is async | Synchronize admission/registration, bound joins, separate graceful vs forced exit |
| Treat fixed configs as universal zero-loss | Quorum, fsync, correlated failure, failover, restore have distinct boundaries | Qualify strict profile in target failure domains; retain recovery copies |
| Build shared shutdown framework first | Contracts, lifecycle, and migrations fail independently | Follow [dependencies](#dependencies); test real durable worker first |

### Deferred until evidence

| Candidate / open decision | Reopen trigger |
| --- | --- |
| Dedicated `river` schema, `WithRiverSchema`, schema provisioning | Ownership/ACL/naming conflict justifies updating checks, grants, and [app-only concurrent index guard](../../../internal/platform/postgres/migrate/validate.go) (start in `app`) |
| `migrations.river_release` table | Admitted manifest + native River history cannot prove a required recovery fact |
| Leased incremental cursor, mandatory `AllowDirect`, fixed batch size | Full retained scan threatens capture deadline (fence stale owners first) |
| Partial unresolved-job index, aggressive autovacuum, scheduled reindex | Populated plans & churn justify write/maintenance cost |
| Generic `BoundedSnooze` helper | Real caller needs repeated postponement |
| Fixed retry/backoff/ACK/connection/shutdown/disk/byte/redrive/catch-up numbers | Measure under real payloads, overlap, saturation, and recovery |
| Mandatory `sync_interval: always` everywhere | Benchmark strict vs alternative on target hardware across latency, throughput, RPO, recovery |
| Structured CloudEvents, automated receipt expiry, fixture identity stack | External consumer, approved replay/deletion window, or real exposure requires it |
| Strict per-entity order, event/archive retention, queue isolation, `UPDATE(kind)` trust limit, production RPO/RTO, concrete identity plane | Real subscriber cannot repair gaps, or product SLO/audit/trust policy exceeds defaults |
| Full shop/compensation, generic saga orchestrator, schema registry, event sourcing, job dashboards, mandatory monitoring servers, multi-region, autoscaling | Concrete product requirement (see [Stage 5 handoff](#stage-5-handoff)) |

## Stage 5 handoff

Before enabling fulfillment, the reference shop owner must settle three cases while keeping [external-effect rules](delivery.md#external-effects) for ambiguous payments (the draft/audit fixture starts no fulfillment):

* **Reserved → confirmed:** Define Inventory's final transition and prove a late release cannot credit a confirmed reservation.
* **Cancellation before reservation:** Preserve early cancellation against the exact reservation ID (or authoritative protocol) to block late creation.
* **Interrupted compensation:** After a definitive refusal, prove another Orders replica finds the durable release obligation, resumes under the original identity, and verifies the outcome (one logical owner supports multiple executors).
