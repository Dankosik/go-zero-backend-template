# Durable local jobs

Use a periodic loop for a harmless read when missing a tick is acceptable. Wait after each completed call. For a required action, save the operation identity, expected state and deadline in the owner's database. Each replica of the durable worker can run River maintenance.

## Enqueue and execute

1. Apply the approved River and service migrations to the owner's database. Keep separate application and worker logins. Serving processes never migrate. Reserve worker backends for the queue, maintenance, local effects and one River listener outside the pool limit.
2. In the producer's service context create one [enqueue.NewInserter](enqueue/client.go). It has no pool. Use `InsertTx(ctx, tx, args, opts)` on the same pgx transaction as the decision. Set `ScheduledAt` from the saved deadline. Roll back every participating write on failure. Reconcile an unknown commit through the original operation identity on the primary.
3. Give each persisted argument shape a stable kind and a compatibility fixture. Use [jobs.Register](client.go) for the kinds this process executes and `jobs.RegisterMaintenance[T]` for retained types on other queues. Registering for maintenance supplies the same River decoder and aliases without enabling another queue. Use the same default retry policy in both roles. Specify one positive concurrency limit per executable queue. Duplicate kinds or conflicting limits are programming errors.
4. Call `jobs.Run(ctx, pool, registry)` with the worker pool and the process lifetime context. The caller owns the pool. Finish registration before starting. Check state, revision and database time inside the local effect transaction. Use `river.JobCompleteTx[*riverpgxv5.Driver]`, verify the returned state is completed and commit. A stale claim may finish only after proving the obligation has ended or a successor covers it.

An external call may succeed before the worker dies. Reuse the original provider key, confirm its outcome and reconcile uncertainty independently. A completion flag alone cannot establish what happened remotely.

## Leader policy and rollout

Workers can implement `ValidateWorker() error` to check required dependencies. `Run` checks these workers before opening the queue, starting maintenance or claiming jobs. Any failure or a registry with no executable queue returns `ErrRegistry` for the whole process. Complete wiring before startup and leave it unchanged while the worker is running.

Every eligible worker uses schema `app`, a generated River client ID and the following local settings. Size production windows from measured outage, repair and replay requirements.

| Setting | Local behavior |
| --- | --- |
| Attempts | Ten by default including the first claim. River owns the fourth-power retry delay with jitter. Avoid snoozing because it restores attempts. |
| Timeouts | Each registered worker inherits the ten-second client timeout even if its own method would disable it. Rescue starts considering running jobs after one minute. |
| Cleanup | Keep completed jobs for seven days. Cancelled and discarded retention each use the literal duration `-1`. Operators own deliberate disposition and deletion. |
| Indexes | A non-nil empty reindex list leaves maintenance privileges with the database owner. |
| Shutdown | Process cancellation stops fetching. River grants one second to finish before cancelling attempt contexts. The caller waits up to three seconds for actual termination. |

Before entering leader election, startup checks all retained job kinds against registered kinds and aliases. `ErrUnknownKind` requires a compatible binary. This check is a snapshot. Stop or upgrade every incompatible replica before enabling a writer that introduces a new kind. Retain decoders across the full supported restore and manual retry window. Roll back only to a binary able to read everything still recoverable. A fetch filter alone cannot protect schema-wide rescue.

On shutdown, a claim that reaches admission after process cancellation skips the worker and waits up to two seconds for River to cancel its attempt context. If cancellation never arrives, the claim fails normally. Workers interrupted by shutdown should return `ctx.Err()` or `context.Cause(ctx)`. River then makes the job available again without spending an attempt or recording a failure, even on the last claim.

River tracks each admitted execution and joins it before closing `Stopped()`. Release dependencies after a normal return. On `ErrDrainTimeout` terminate the process immediately without running dependency cleanup. An executor may still be using those resources. Allow enough supervisor grace for shutdown and any additional connection drain.

## Detect and repair stalled work

The worker logs queue, kind, attempt, duration, overdue milliseconds and a bounded outcome. A worker can return `river.JobCancel(err)` to cancel the job permanently. The worker middleware preserves cancellation and shutdown signals through single-error wrappers and removes private error text. Joined errors count as ordinary failures. Inspect the owner database independently because a crash may suppress a final log. This query shows the local backlog without exporting job arguments or identifiers.

```sql
SELECT EXISTS (SELECT FROM app.river_leader WHERE expires_at > now()) AS leader_present;

SELECT queue, kind, state, count(*) AS jobs,
       max(now() - scheduled_at) FILTER (WHERE scheduled_at <= now()) AS oldest_due,
       max(now() - attempted_at) FILTER (WHERE state = 'running') AS longest_running
FROM app.river_job
WHERE state <> 'completed'
GROUP BY queue, kind, state;
```

Check leader presence, compatible registrations, queue capacity, role grants and database health when overdue age grows. A last claim can exhaust attempts before execution. Inspect the original business decision and any external evidence first. For authorized retries, save the repair decision and `JobRetryTx` on the same transaction. Retain unresolved history and close admission before exhausting storage. Never infer a successful effect from an empty queue.
