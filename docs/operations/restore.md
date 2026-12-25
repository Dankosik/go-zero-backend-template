# Recover independent histories

[Operations overview](README.md) · [Messaging architecture](../architecture/messaging.md) · [Release handoff](release.md)

Use this recovery model whenever a database, broker stream, or durable consumer may have rolled back or diverged relative to another service's history. Independently backed-up databases, JetStream streams, and external providers do not converge automatically—an incident lead coordinates cutover while each service owner verifies its own durable state. Keep affected traffic closed while any surviving event lacks a verified decision, an external side effect remains unknown, or a history gap is unexplained.

## Fence before restoring

1. **Freeze writers and dispatch:** Record incident start time, affected owners, and last verified outcomes. Stop API writes, worker claims, redrives, consumer pulls, and external provider sends; revoke stale credentials and terminate active sessions so delayed transactions cannot commit.
2. **Preserve evidence and timelines:** Retain surviving records, operator journals, and encrypted backups. Record database backup timestamps and timelines, broker stream names and generations, and consumer progress. Assign a new stream generation to every recreated or divergent stream so old sequences and advisories are never confused with new ones.
3. **Restore owner stores in isolation:** Restore each service's full database (business state, idempotency receipts, jobs, inbox receipts, quarantine, recovery journals, and migration history) into isolated targets with fresh credentials. Verify applied migrations, role grants, and compatible readers before granting runtime access.
4. **Restore broker and consumers:** Provision streams and durable consumers matching the approved retention, replication, deduplication, and acknowledgement profile. Fence obsolete reconciliation coverage and rebuild disposable caches from scratch.

## Compare evidence and reconcile

Exchange restricted, sanitized owner exports (keeping raw payloads and credentials out of logs) and resolve each divergence class conservatively:

| Divergence | Recovery rule |
| --- | --- |
| Downstream event survives a lost producer decision | Producer restores its decision, saved reply, and publication obligation from an authoritative later backup or verified journal—never accept a replacement decision under the same idempotency key. |
| Confirmed producer obligation missing from broker | Producer verifies retained obligation bindings and republishes only proven missing events under their original event IDs and immutable bytes. |
| Subscriber behind an advanced broker cursor | Subscriber re-reads from a verified earlier boundary under the same logical consumer, comparing against saved inbox outcomes before acknowledging. |
| Broker cursor behind subscriber state | Re-consume through the same transactional inbox; matching receipts re-acknowledge cleanly while conflicts quarantine for review. |
| Source history expired before capture | Record the exact unverified sequence range, owner, and evidence; close only on surviving proof from the producer or explicit owner disposition. |
| External provider acknowledgement lost | Provider owner inquires under the saved provider reference while dispatch stays fenced and dependent holds (such as stock reservations) remain intact until a verified terminal outcome is recorded. |

## Verify and reopen

1. Re-run reconciliation across all unresolved gaps, pending revisions, retry budgets, and uncertain external operations.
2. Document repaired counts, confirmed versus potential loss, elapsed recovery time, and explicit owner sign-off for any remaining uncertainty.
3. Open a bounded canary on fresh connections: replay a prior idempotent key, submit one new intent, and verify durable publication and a single downstream effect.
4. Ramp traffic gradually within spare capacity and backlog-age bounds; immediately re-fence admission and preserve evidence on any mismatch.

## Qualify recovery before relying on it

Backups alone prove neither RPO nor RTO. Rehearse isolated off-host restores, broker leader loss across failure domains, lost final-delivery advisories, divergent stream generations, and interrupted external provider calls before claiming production recovery targets—and re-qualify after topology, storage, or provider changes.
