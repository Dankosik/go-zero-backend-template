# Draft expiry rehearsal

Run from the template root with Docker available. The [test](../../integration/expiryworker/recovery_test.go) provisions an isolated PostgreSQL server, applies the Orders migrations, uses separate API and worker credentials and runs worker processes without NATS. The test controller uses a separate administrative connection to observe outcomes and inject faults.

```sh
go test -count=1 ./internal/platform/jobs ./examples/messaging/orders/integration/expiry
go test -count=1 -tags=integration ./examples/messaging/orders/integration/expiryworker
```

The producer saves a deadline and [versioned check](../expiry/schedule.go) on the same transaction. The database supplies the deadline's precision. The worker uses PostgreSQL transaction time, tenant, draft, status and expected revision. A successful transition increments the revision once. Completion, any new wake-up and the effect share one commit. After a commit error, the worker checks the primary once for the matching completed job and draft. The check has its own 250 ms budget even if the attempt was cancelled. Missing proof leaves recovery to River and the service owner.

| Intervention | Evidence to inspect |
| --- | --- |
| Roll back a save, save again and kill the elected worker with SIGKILL before the deadline | Empty draft and job tables after rollback. The original job remains scheduled with zero attempts after the crash. The next leader completes that job once at the saved deadline or later and stops cleanly on SIGTERM. |
| Pause the revision 4 claimant across extension or cancellation | The old check completes without expiry. Only the scheduled revision 5 can expire the extended draft. Its span links to the extension. Cancellation runs through [repository.Store.Cancel](../repository/cancel.go) and remains terminal. See [cancel_race_test.go](../../integration/handler/cancel_race_test.go) for two-transaction races with both winners and lost COMMIT replies. |
| Force an early claim or remove successor coverage | The early check schedules a replacement at the saved deadline. An uncovered revision remains unmodified with retained failure evidence. |
| Replace the completion state or withhold the reply to COMMIT | A rejected completion rolls back expiry. A cancelled attempt confirms the committed transition on another connection. Cutting all connections leaves the outcome unconfirmed. |
| Attempt leadership with an unknown retained kind | Startup fails before election. The other queue's running job stays untouched. |
| Kill the claimant during COMMIT and before a second job's final Work | One transaction aborts. The next leader rescues the interrupted work, schedules a pending check and retains the exhausted job without a transition. |
| Age terminal jobs, drain overlapping processes and block cancellation | Cleanup removes old completions only. A successor can finish an interrupted final attempt without a recorded failure. A forced exit leaves a running claim. |
| Return an explicit job cancellation or panic with a marker | River cancels the former job and discards the latter on its last attempt. Neither marker reaches persisted errors. |

The fault test ages `attempted_at` by two minutes and `finalized_at` by thirty days to exercise the real rescuer and cleaner. These are synthetic ages. Election follows River's normal lease. No delivery time or production recovery objective follows from this rehearsal.

For an unresolved draft, inspect its current status, revision and deadline together with active and exhausted checks. Preserve the original evidence. Resolve missing rows or missing successor coverage before authorizing a retry or scheduling the current revision. Never update an old job's expected revision in place. Every subsequent edit that keeps a draft open must cover its new revision in the same commit. A future placement operation must check the authoritative deadline at its own decision point, including while an overdue check waits to run.
