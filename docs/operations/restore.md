# Recover independent histories

[Operations overview](README.md) · [Messaging architecture](../architecture/messaging.md) · [Release handoff](release.md)

Use this recovery model whenever a database, broker stream, or durable consumer may have rolled back or diverged relative to another service's history. Independently backed-up databases, JetStream streams, and external providers do not converge automatically—an incident lead coordinates cutover while each service owner verifies its own durable state. Keep affected traffic closed while any surviving event lacks a verified decision, an external side effect remains unknown, or a history gap is unexplained.

## Fence before restoring

1. **Freeze writers and dispatch:** Record incident start time, affected owners, and last verified outcomes. Stop API writes, worker claims, redrives, consumer pulls, and external provider sends; revoke stale credentials and terminate active sessions so delayed transactions cannot commit.
2. **Preserve evidence and timelines:** Retain surviving records, operator journals, and encrypted backups. Record database backup timestamps and timelines, broker stream names and generations, and consumer progress. Assign a new stream generation to every recreated or divergent stream so old sequences and advisories are never confused with new ones.
3. **Restore affected stores in isolation.** Preserve surviving histories. Restore each affected service's full database (business state, idempotency receipts, jobs, inbox receipts, quarantine, and migration history) into isolated targets with fresh credentials. Verify applied migrations, role grants, compatible readers and any erasures since the backup before granting runtime access.
4. **Check broker and consumers.** Keep surviving streams and cursors intact for comparison. Where replacement is necessary, provision streams and durable consumers matching the approved retention, replication, deduplication, and acknowledgement profile. Rebuild disposable caches from scratch and verify consumer positions against restored inbox state.

## Compare evidence and reconcile

Exchange restricted, sanitized owner exports (keeping raw payloads and credentials out of logs) and resolve each divergence class conservatively:

| Divergence | Recovery rule |
| --- | --- |
| Downstream event survives a lost producer decision | Producer restores its decision, saved reply, and publication obligation from an authoritative later backup or verified journal—never accept a replacement decision under the same idempotency key. |
| Confirmed producer obligation missing from broker | Producer verifies retained obligation bindings and republishes only proven missing events under their original event IDs and immutable bytes. |
| Subscriber behind an advanced broker cursor | Inspect from a verified earlier boundary. Account for effects that survived elsewhere before replaying missing work through the same logical consumer. |
| Broker cursor behind subscriber state | Re-consume through the same transactional inbox; matching receipts re-acknowledge cleanly while conflicts quarantine for review. |
| Source history expired before capture | Record the exact unverified sequence range, owner, and evidence; close only on surviving proof from the producer or explicit owner disposition. |
| External provider acknowledgement lost | Provider owner inquires under the saved provider reference while dispatch stays fenced and dependent holds (such as stock reservations) remain intact until a verified terminal outcome is recorded. |

For Payments, verify the restored [settlement mode](README.md#payments-settlement-mode) against the release decision before starting any worker. Reconciliation can query status and record a proven result with its required publication. It cannot initiate a charge. Only the execution worker can [resume an eligible attempt](README.md#overdue-payments). If the fact and publication survived, trace the original event through the Inventory inbox and verify the corresponding reservation decision.

### Example when only Mail rolls back

Suppose the provider accepted an invitation email and Mail is restored to just before it consumed the event. Invitations and JetStream still have the event. The restored database has neither the inbox receipt nor the delivery. Replaying even the original bytes can allocate a fresh delivery ID and send a second email under a different provider key.

1. Keep pulls, redrive and sends stopped. Match the retained event and invitation to the original delivery ID using a later backup or verified journal. Check the [replay and retention limits](../architecture/messaging.md#when-can-evidence-expire) against the original timeline.
2. With verified acceptance, recover the inbox receipt and completed delivery together and verify that no pending job can resend it. Resume only work proven outstanding and still eligible under the original identity.
3. If the reference is missing, provider evidence is unavailable or the result is ambiguous, record an unresolved case with its owner. Keep affected work fenced for manual reconciliation. An expired key or empty lookup cannot establish that the original send failed.

The same risk applies to local mail after a database restore. One invitation can have multiple legitimate deliveries. Match the creation and each requested resend to its own receipt, delivery and provider evidence. Never request another send to resolve uncertainty about an earlier one.

## Verify and reopen

1. Re-run reconciliation across all unresolved gaps, pending revisions, retry budgets, and uncertain external operations.
2. Document repaired counts, confirmed versus potential loss, elapsed recovery time, and explicit owner sign-off for any remaining uncertainty.
3. Open a bounded canary on fresh connections: replay a prior idempotent key, submit one new intent, and verify durable publication and a single downstream effect.
4. Ramp traffic gradually within spare capacity and backlog-age bounds; immediately re-fence admission and preserve evidence on any mismatch.

## Qualify recovery before relying on it

Backups alone prove neither RPO nor RTO. Rehearse isolated off-host restores, broker leader loss across failure domains, lost final-delivery advisories, divergent stream generations, and interrupted external provider calls before claiming production recovery targets—and re-qualify after topology, storage, or provider changes.
