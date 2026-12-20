# Second Stage 4 design review

[Guide](README.md) · [Implementation plan](implementation.md) · [Failure matrix](failures.md) · [Acceptance](verification.md)

The parallel Stage 4 study and the original guide both examined [the same Stage 3 implementation](https://github.com/Dankosik/go-zero-backend-template/tree/7ec898353506cc06cb8ac57628cb5d6c722da682). This record captures the team's design choices for implementation. Section numbers below identify the proposals in the second study. Source inspection and failure traces informed the choices. Actual role grants, runtime behavior, throughput and release readiness still require [qualification](verification.md). The formal ADRs keep their current status.

## Adopted with explicit boundaries

| Study sections | Decision and reason | Owning document |
| --- | --- | --- |
| 1.3, 4.4, 9 | Reuse Stage 3's 500 `outcome_unknown`. For new Orders distinguish 422 changed intent from 409 in-progress and stale revision. Match a historical response by business values. A deadline alone cannot establish rollback | [HTTP semantics](draft.md#http-outcomes-for-orders) |
| 5.1–5.2 | Emit UTC microseconds, compare the retained raw time and keep all available header values. Persist destination, immutable attributes and original bytes to survive precision loss and routing changes | [Wire profile](contracts.md#preserve-time-and-header-evidence) |
| 4.4, 5.4 | Use conditional draft expiry to demonstrate brokerless scheduling. Check the expected revision as well as state and deadline. Bound any snoozes by age and count because they can preserve the ordinary attempt budget | [Local work](jobs.md#draft-expiry) |
| 5.2–5.3 | Keep evidence of unverified history with start, filter and stream generation. Recheck FirstSeq and generation, and distinguish post-window duplicates from missing work. A lost interval cannot establish how many matching events existed | [Coverage](recovery.md#unverified-history) |
| 5.2, 8.4 | Retain quarantine state, preserve original reasons and forbid automatic redrive of malformed or contradictory identities. Record a bounded attempt before dispatch. Commit case closure with the effect and reconcile an ambiguous result | [Redrive](recovery.md#controlled-redrive) |
| 6.1–6.3 | Declare roles per owner, verify grants after upgrade, extend existing products additively and provision once per owner. The history guard must account for consumers without an application login | [PostgreSQL](postgres.md#validate-the-selected-roles) |
| 6.3, 11 | Keep add-worker separate from creating a new service. Distinguish ticker and durable smoke, separate optional assets, check linked imports and notices and retain event and River job fixtures | [Product](product.md#check-the-command-boundary) and [compatibility](verification.md#persisted-compatibility-fixtures) |
| 8.2–8.4 | Isolate reply subjects by role, validate effective delivery settings, bound admission and recovery traffic, and use hysteresis with measured capacity signals | [Transport](delivery.md#isolate-replies-by-role) and [capacity](operations.md#decide-when-to-reopen) |
| 8.3 | Coordinate admission closure with registration of in-flight work. Join active work and observe connection closure, including a final buffered delivery | [Lifecycle](operations.md#buffered-callbacks-and-connection-closure) |

## Rejected approaches

| Proposal | Reachable failure or cost | Decision |
| --- | --- | --- |
| Scan only through AckFloor or only pending sequences (section 5.3) | An earlier delayed NAK holds the floor while a later exhausted delivery vanishes from pending. A handler can still commit after timeout | [Scan to a fixed LastSeq](recovery.md#why-ackfloor-cannot-bound-the-scan) independently of the consumer. Revisit active work and reconcile before replay |
| Infer exhaustion from missing Inbox or infer loss from every skipped sequence (section 5.3) | A handler may still own the transaction, an unrelated subject may occupy the position or expiry may race the read | Keep uncertainty visible. Verify the subscription start, generation, filter, retention and existing outcomes |
| Key physical quarantine solely by stream name and sequence (section 5.2) | A recreated stream can reuse a position for another event | Include generation and logical consumer. Keep the business key stable across recovery cursors |
| Count failed redrives only after rollback, or mark unknown COMMIT failed (section 8.4) | A crash loses an attempt. A late failure update can overwrite a committed resolution | Admit an identified attempt first. Update conditionally after proven rollback. Reconcile an unknown outcome |
| Hold the release lock on one connection and issue River DDL on another (section 6.2) | Losing the first session frees the lock while DDL can continue. Another migrator may enter, violating [ADR 011](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/011-postgres.md) | Qualify [one executing session](postgres.md#first-integration-experiment). Pool size alone cannot prove this |
| Deny all API UPDATE and grant `river_job_notify()` on the final schema (section 6.2) | Standard InsertTx includes DO UPDATE on kind. Migration 004 drops that function | Exercise the [actual insert SQL and final routines](postgres.md#candidate-enqueue-permissions), including the narrow column grant and negative controls |
| Use a single mandatory `--messaging` bundle (section 6.3) | Local tasks would install NATS and plain subscribers would acquire River distribution obligations | Keep independent selections and prove the [export matrix](verification.md#product-matrix) |
| Use table size alone and reopen on probe failure (section 8.2) | WAL or other databases can fill the disk while the table stays small. Allocated pages can stay large after draining | Use measured headroom and fresh evidence for close and reopen decisions |
| Check a draining flag once, then Drain followed by immediate Close (section 8.3) | A callback can start after admission closes. Buffered callbacks still run and connection drain is asynchronous | Coordinate admission, bound joins and explicitly distinguish graceful from forced exit |
| Treat fixed settings as a universal guarantee of zero loss (section 7–8) | Quorum, disk sync, correlated failure, database promotion and administrative recovery have distinct boundaries | Qualify the strict profile in the owner's failure domains and preserve recovery copies |
| Combine the work into eight larger PRs and begin with a shared shutdown framework (section 11–12) | Contract tooling, lifecycle and migrations have independent failure modes and rollback points | Keep [14 focused steps](implementation.md#dependencies). Exercise the actual durable worker before extracting shared lifecycle helpers |

## Deferred until there is evidence

| Candidate | Reopen when |
| --- | --- |
| Dedicated `river` schema, `WithRiverSchema` and optional schema provisioning | Independent ownership, access control or a demonstrated naming conflict justifies changes to connection checks, object verification, grants and the [app-only concurrent index guard](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/dev/migrate/main.go#L189-L192). Start in `app` |
| Additional `migrations.river_release` table | The admitted release manifest and River's own ordered history cannot establish a required recovery fact |
| Leased incremental cursor, mandatory AllowDirect and fixed batch size | A measured full pass approaches the retention deadline. Preserve unresolved positions and fence stale ownership before optimizing |
| Partial index over unresolved jobs, aggressive autovacuum and scheduled reindex | Populated query plans and measured churn justify the write and maintenance cost. Exclude resolved dispositions and distinguish future schedules |
| A generic BoundedSnooze helper, a bundle shortcut or automatic three-way upgrades | A real caller needs repeated postponement, adopters need a shortcut or Stage 7 owns the wider upgrade contract |
| Fixed retry counts, backoff caps, ACK multipliers, four service connections, shutdown seconds, disk percentages, byte estimates, redrive caps and catch-up rates | Measure with representative payloads, worker overlap, saturation and recovery. The study's examples are candidate experiments |
| Require `sync_interval: always` everywhere | Compare the explicit strict option against the chosen alternative on target hardware. Record storage, throughput, latency, RPO and recovery coverage before selecting a deployment policy |
| Structured CloudEvents translation, automated receipt expiry or a new identity stack in the fixture | An external consumer, approved replay and deletion windows, or the actual exposure profile requires it. No synthetic identity enters exports |

## Stage 5 handoff

The reference shop owner should settle three additional cases before enabling fulfillment.

* Define the final Inventory transition from reserved to confirmed. Prove a late release cannot credit a confirmed reservation.
* Deliver cancellation before reservation. Preserve an early cancellation against the exact reservation ID or use another authoritative protocol that prevents late creation of a cancelled reservation.
* Interrupt compensation after a definitive refusal. Prove another Orders replica can find the durable release obligation, resume it under the original identity and verify the outcome. A single logical owner is compatible with several independent executors.

Retain the [external-effect rules](delivery.md#external-effects) for ambiguous payment outcomes. The first draft and audit fixture still starts no fulfillment.
