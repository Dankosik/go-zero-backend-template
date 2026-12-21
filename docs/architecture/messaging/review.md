# Messaging design alternatives

[Guide](README.md) · [Dependencies](implementation.md) · [Failure matrix](failures.md) · [Acceptance](verification.md)

## Rejected approaches

| Proposal | Reachable failure or cost | Decision |
| --- | --- | --- |
| Scan only through AckFloor or only pending sequences | An earlier delayed NAK holds the floor while a later exhausted delivery vanishes from pending. A handler can still commit after timeout | [Scan to a fixed LastSeq](recovery.md#why-ackfloor-cannot-bound-the-scan) independently of the consumer. Revisit active work and reconcile before replay |
| Infer exhaustion from missing Inbox or infer loss from every skipped sequence | A handler may still own the transaction, an unrelated subject may occupy the position or expiry may race the read | Keep uncertainty visible. Verify the subscription start, generation, filter, retention and existing outcomes |
| Key physical quarantine solely by stream name and sequence | A recreated stream can reuse a position for another event | Include generation and logical consumer. Keep the business key stable across recovery cursors |
| Count failed redrives only after rollback, or mark unknown COMMIT failed | A crash loses an attempt. A late failure update can overwrite a committed resolution | Admit an identified attempt first. Update conditionally after proven rollback. Reconcile an unknown outcome |
| Hold the release lock on one connection and issue River DDL on another | Losing the first session frees the lock while DDL can continue. Another migrator may enter, violating [ADR 011](../../decisions/011-postgres.md) | Qualify [one executing session](postgres.md#first-integration-experiment). Pool size alone cannot prove this |
| Deny all API UPDATE and grant `river_job_notify()` on the final schema | Standard InsertTx includes DO UPDATE on kind. Migration 004 drops that function | Exercise the [actual insert SQL and final routines](postgres.md#candidate-enqueue-permissions), including the narrow column grant and negative controls |
| Require every process to use the whole messaging stack | Local tasks would require NATS and plain subscribers would acquire River distribution obligations | Check [command independence](verification.md#command-independence) |
| Use table size alone and reopen on probe failure | WAL or other databases can fill the disk while the table stays small. Allocated pages can stay large after draining | Use measured headroom and fresh evidence for close and reopen decisions |
| Check a draining flag once, then Drain followed by immediate Close | A callback can start after admission closes. Buffered callbacks still run and connection drain is asynchronous | Coordinate admission, bound joins and explicitly distinguish graceful from forced exit |
| Treat fixed settings as a universal guarantee of zero loss | Quorum, disk sync, correlated failure, database promotion and administrative recovery have distinct boundaries | Qualify the strict profile in the owner's failure domains and preserve recovery copies |
| Begin with a shared shutdown framework | Contract tooling, lifecycle and migrations have independent failure modes and rollback points | Respect the [dependencies](implementation.md#dependencies). Exercise the actual durable worker before extracting shared lifecycle helpers |

## Deferred until there is evidence

| Candidate | Reopen when |
| --- | --- |
| Dedicated `river` schema, `WithRiverSchema` and optional schema provisioning | Independent ownership, access control or a demonstrated naming conflict justifies changes to connection checks, object verification, grants and the [app-only concurrent index guard](../../../internal/platform/postgres/migrate/validate.go). Start in `app` |
| Additional `migrations.river_release` table | The admitted release manifest and River's own ordered history cannot establish a required recovery fact |
| Leased incremental cursor, mandatory AllowDirect and fixed batch size | A measured full pass approaches the retention deadline. Preserve unresolved positions and fence stale ownership before optimizing |
| Partial index over unresolved jobs, aggressive autovacuum and scheduled reindex | Populated query plans and measured churn justify the write and maintenance cost. Exclude resolved dispositions and distinguish future schedules |
| A generic BoundedSnooze helper | A real caller needs repeated postponement |
| Fixed retry counts, backoff caps, ACK multipliers, four service connections, shutdown seconds, disk percentages, byte estimates, redrive caps and catch-up rates | Measure with representative payloads, worker overlap, saturation and recovery. The study's examples are candidate experiments |
| Require `sync_interval: always` everywhere | Compare the explicit strict option against the chosen alternative on target hardware. Record storage, throughput, latency, RPO and recovery coverage before selecting a deployment policy |
| Structured CloudEvents translation, automated receipt expiry or a new identity stack in the fixture | An external consumer, approved replay and deletion windows, or the actual exposure profile requires it. Keep synthetic identities in tests |

## Stage 5 handoff

The reference shop owner should settle three additional cases before enabling fulfillment.

* Define the final Inventory transition from reserved to confirmed. Prove a late release cannot credit a confirmed reservation.
* Deliver cancellation before reservation. Preserve an early cancellation against the exact reservation ID or use another authoritative protocol that prevents late creation of a cancelled reservation.
* Interrupt compensation after a definitive refusal. Prove another Orders replica can find the durable release obligation, resume it under the original identity and verify the outcome. A single logical owner is compatible with several independent executors.

Retain the [external-effect rules](delivery.md#external-effects) for ambiguous payment outcomes. The first draft and audit fixture still starts no fulfillment.
