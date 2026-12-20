# Recover independent messaging histories

[Incident response](README.md) · [Recovery decisions](../architecture/messaging/recovery.md) · [Release and rollback](release.md)

Use this procedure when a database, stream or durable consumer can be older than another owner's history. The incident lead coordinates the cutover. Each owner verifies its own data and signs off on unresolved consequences. Keep affected traffic closed if a surviving event lacks a decision, a payment outcome is unknown or a gap has no explanation.

## Fence before restoring

1. Record the incident start time, affected owners and last verified outcomes. Stop new writes, claims, redrives, pulls and provider dispatch. Revoke obsolete access and terminate existing sessions. Check a delayed transaction cannot commit and a new connection under the old identity fails. Confirm the previous broker and provider credentials cannot dispatch. Account for requests already in flight.
2. Preserve surviving records and the operator journal. Keep original backup media, encrypted and access restricted. Record backup times, PostgreSQL timelines, stream names and generations, subscription starts, filters and progress. Assign a new generation to every divergent stream. Never resolve an old advisory by sequence alone.
3. Use isolated targets with new credentials. Restore each complete owner database, including replay, jobs, receipts, pending work, quarantine, decisions and migration history. For a shared PostgreSQL server, recover the original cluster timeline separately before extracting an owner. Check the approved release package, roles, grants, histories and readers against each recovered database. Preserve applied migrations. Keep operator access separate from runtime admission.
4. Restore the broker and durable consumers independently. Compare storage, replication, retention, duplicate interval, filter, start, ACK policy and limits with the approved profile. Verify current replicas and retained first and last sequences. Fence old coverage and rebuild disposable caches.

## Compare evidence and repair

Exchange restricted owner exports. Keep raw payloads, identifiers and credentials out of incident logs. Compare scoped request keys, saved responses, draft revisions and publication bindings with the actual retained route, immutable attributes and payload bytes. Compare Audit receipts and effects under the original logical subscriber. Preserve the observed differences before any repair.

| Observation | Recovery owner and required proof |
| --- | --- |
| An event survives a lost producer decision | Orders locates an authoritative later backup or verified journal. Restore the decision, original response, publication job and outstanding deadline together. Never accept a replacement decision under that key. |
| Confirmed publication is absent from the restored stream | Orders verifies its retained binding and obligations, then republishes only proven missing occurrences under their original IDs. Inspect each stored message after confirmation. A reused sequence can identify different bytes. |
| Audit is behind a fully advanced cursor | Audit opens a recovery pull at a verified earlier boundary. Keep the same logical subscriber and compare saved outcomes before acknowledging. Reconcile unresolved cases using the original attempt journal. |
| A durable cursor is behind Audit | Consume again through the same Inbox. Compare original attributes, digest and effect. Resolve conflicts through quarantine. |
| A source record expired | Retain the uncertain interval. Check surviving producer, subscriber and quarantine evidence. Record the exact range, owner, time and evidence for verification or an explicit disposition with affected dependents and remaining loss. |
| A provider acknowledgement was lost | The payment owner inquires under the saved reference. Keep dispatch fenced and the matching reservation held while uncertain. A confirmed success prevents compensation. A confirmed decline can release its own reservation once. |

Run reconciliation again. Check every unresolved interval, earlier pending revision, retry budget and unknown provider attempt. Record repaired counts, potential and confirmed loss separately, elapsed time and the oldest recovered decision. Require documented owner approval for remaining uncertainty. Preserve the disputed history and stop affected work if it cannot be resolved safely. When approved, enable a canary, replay an old key, submit one new intent and verify its publication and one local effect through fresh connections. Increase traffic only while capacity and oldest unresolved age stay within the approved limits. On a mismatch, close admission again and preserve both histories.

## Run the disposable rehearsal

From the template root with the repository Go toolchain and Docker available, run

```sh
bash dev/tools.sh messaging
PATH="$PWD/.tools/bin:$PATH" go test -tags messaging -count=1 -v -timeout=10m \
  -run '^(TestReplicatedDelivery|TestStaggeredRestore)$' ./tests/resilience
```

* [Replicated delivery](../../tests/resilience/replication_test.go) uses three loopback NATS processes, file storage and synchronous disk writes. It kills the stream leader with an unacknowledged pull, observes redelivery on the remaining quorum and loses the final advisory. The independent scan must capture the original and a bounded redrive must apply it. A publication after the duplicate window while a follower is down must return through the existing Inbox. The test waits for both stream and durable replicas to catch up.
* [Staggered restore](../../tests/resilience/restore_test.go) takes PostgreSQL logical dumps and NATS CLI stream backups with consumers. It restores into a separate PostgreSQL container and separate single-node brokers. It exercises all four divergences above, an expired original, reused sequences and [a payment simulator](../../tests/resilience/provider_test.go) that accepts an HTTP request and drops the reply. The test reports time from fencing through a new confirmed canary and residual loss for this known fixture history.

Both use disposable credentials and test-only coordination. The local cluster shares one machine. Qualify actual failure domains, production trust and credential rotation, encrypted off-host restore and PostgreSQL point-in-time recovery, disk sync latency, real provider semantics and agreed recovery objectives separately under [deployment-owner verification](../architecture/messaging/verification.md#c-deployment-owner).
