# Recover independent messaging histories

[Incident response](README.md) · [Recovery decisions](../architecture/messaging/recovery.md) · [Release and rollback](release.md)

Use whenever a DB, stream, or durable consumer may lag behind another owner's history. Incident lead coordinates cutover; each owner verifies its own data and signs off on unresolved consequences. Keep affected traffic closed while any surviving event lacks a decision, a payment outcome is unknown, or a gap is unexplained.

## Fence before restoring

1. **Freeze writers & dispatch:** Log start time, affected owners, last verified outcomes. Stop writes, claims, redrives, pulls, provider dispatch; revoke obsolete access, terminate sessions. Verify delayed transactions cannot commit, old DB/broker/provider creds fail, and in-flight requests are accounted for.
2. **Preserve evidence & timelines:** Keep surviving records, operator journal, encrypted access-restricted backups. Record backup times, PG timelines, stream names/generations, subscription starts/filters/progress. Assign a new generation to every divergent stream; never resolve old advisories by sequence alone.
3. **Restore owner DBs in isolation:** Restore each full owner DB (replay, jobs, receipts, pending work, quarantine, decisions, migrations) to isolated targets with fresh creds (on shared PG servers, recover the cluster timeline first before extracting an owner). Check release package, roles, grants, applied migrations, readers; keep operator access separate from runtime admission.
4. **Restore broker & consumers:** Match storage, replication, retention, duplicate interval, filter, start, ACK policy, limits to approved profile. Verify replicas and retained first/last sequences, fence old coverage, rebuild disposable caches.

## Compare evidence and repair

Exchange restricted owner exports (no raw payloads, IDs, or creds in logs). Compare scoped keys, saved responses, draft revisions, and publication bindings vs retained routes, immutable attributes, and payload bytes; compare Audit receipts/effects under the original logical subscriber; keep all diffs before repairing.

| Observation | Recovery owner & required proof |
| --- | --- |
| Event survives lost producer decision | Orders restores decision, original response, publication job, and deadline together from an authoritative later backup or verified journal. Never accept a replacement decision under that key. |
| Confirmed publication missing from stream | Orders verifies retained binding/obligations, republishes only proven missing events under original IDs, and inspects each stored message (reused sequences can hold different bytes). |
| Audit behind advanced cursor | Audit pulls from a verified earlier boundary under the same logical subscriber, compares saved outcomes pre-ACK, and reconciles unresolved cases via attempt journal. |
| Durable cursor behind Audit | Re-consume via same Inbox; compare attributes, digest, effect; resolve conflicts via quarantine. |
| Source record expired | Retain uncertain interval; inspect producer/subscriber/quarantine evidence; record exact range, owner, time, evidence for verification or explicit disposition (with dependents and remaining loss). |
| Provider acknowledgement lost | Payment owner inquires under saved ref while dispatch stays fenced and reservation held. Confirmed success blocks compensation; confirmed decline releases reservation once. |

**Reconcile and reopen:**

1. Re-run reconciliation over all unresolved intervals, pending revisions, retry budgets, and unknown provider attempts.
2. Record repaired counts, potential vs confirmed loss, elapsed time, oldest recovered decision; get documented owner sign-off for remaining uncertainty (keep closed and preserve disputed history if unresolved).
3. On approval, open a canary on fresh connections: replay an old key, submit one new intent, verify publication + one local effect.
4. Ramp traffic only within capacity and oldest-unresolved-age limits; close admission and preserve both histories on any mismatch.

## Qualify the deployment

Rehearse before relying on recovery and after topology, storage, backup, or provider changes. Log RPO/RTO, releases, intervention, healthy control, timings, residual loss, reopen/stay-closed decision; protect captures as production data.

* **Replication:** Verify normal delivery, drop stream leader during unacknowledged pull (check quorum, redelivery, retained bytes, durable progress, single effect), drop last advisory and measure capture pre-expiry; test follower outage, publication past duplicate window, catch-up, disk sync, failure domains.
* **Independent histories:** Recover encrypted backups into isolation; test cursor ahead of subscriber, reused sequence in another generation, expired original, stale creds, in-flight work, interrupted recovery decisions, applied migrations, effects, fresh canary; measure fencing → verified canary (missing decisions without an authoritative copy may need manual settlement or permanent key closure).
* **External effects:** Persist intent + provider ref pre-dispatch, interrupt post-accept pre-reply, restart fenced; verify repeated callers see unresolved decision; query provider under original ref and compare action count vs ledger (missing/inconclusive keeps action + release blocked — escalate); verify confirmed decline compensates once. No live external payment gateway integration ships here; local exercises use the simulated payment fixture in [`examples/payments/`](../../examples/payments/README.md).

## Check the local recovery path

Follow [Messaging prerequisites](../../tests/messaging.md#reproduce-a-failure) and run from repo root with Docker:

```sh
just tools
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -mod=readonly -tags=integration -count=1 -p=1 -v -timeout=10m \
  ./tests/resilience ./tests/compatibility/messaging
```

[`reconcile_test.go`](../../tests/resilience/reconcile_test.go) checks stalled ACK floors, lost final notices, approved repairs, expiry, and conflicting generations on a disposable broker; [`tests/compatibility/messaging/README.md`](../../tests/compatibility/messaging/README.md) recovers stored work in disposable DBs. Replication, backups, provider behavior, and RPO/RTO remain deployment exercises above.
