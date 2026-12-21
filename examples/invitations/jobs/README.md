# Prepare an invitation for local dispatch

Use this variant when one application must prepare a dispatch after [creating an invitation](../internal/svc/postgres.go). One invitation ID identifies one dispatch. The deadline is 24 hours after the creation transaction starts. Decide whether this policy suits the product before enabling writers.

1. Keep the [base migrations](../migrations/) and append [00003_river.sql](migrations/00003_river.sql). Combine the [base verification query](../verify.sql) and [dispatch check](verify.sql) as two parenthesized subqueries joined by `SELECT (…) AND (…)`. Remove inner trailing semicolons. Use the [River-enabled command](cmd/migrate/main.go) with [separate logins](../../../internal/platform/postgres/README.md#select-and-add-a-worker). Run the command from the directory containing the combined migrations and verification query. It applies native River migrations before dependent Goose SQL.
2. Take [the API command](cmd/api/main.go), [producer](producer/enqueue.go) and [jobs/enqueue](../../../internal/platform/jobs/enqueue/). The command constructs the producer once and passes its insert permission check and enqueue function to [app.Run](../internal/app/server.go). Startup and readiness check insert access. Only the winning transaction inserts the dispatch row and `invitation_dispatch_v1` job. Propagate any error to roll back all writes. The API needs no worker pool, broker or event contract.
3. Run [the worker](worker/worker.go) in a separate process with [platform jobs](../../../internal/platform/jobs/). Rewrite the imports for the product. Open `postgres.NewWorkerPool` with the worker login and a bounded startup context. Call `worker.Run` with the process context. Cancel it on shutdown and wait for return before closing the pool. Exit immediately without closing resources on `jobs.ErrDrainTimeout`. The product supplies the command, settings, backend budget and supervisor. Deploy compatible readers before the writer. This example owns only the default queue. Register all retained kinds on every eligible leader before sharing the database with another queue.

The worker locks the invitation through a view that exposes only ID and revocation. After acquiring the dispatch row it checks database time. A revoked or expired invitation records `cancelled_at`. Otherwise it records `prepared_at`. Both decisions are terminal, including after access is restored. The local decision and River completion commit together. Before any later external send, recheck eligibility and reconcile uncertain provider calls against the original send reference. Nothing here contacts a mail provider.

## Check recovery locally

With local Docker, run from the repository root.

```sh
go test -count=1 -race -tags=integration -run '^TestInvitationDispatch$' ./examples/invitations/integration
```

[TestInvitationDispatch](../integration/recovery_test.go) uses the actual roles and worker. Its temporary database, artificial failures and restored job are test inputs. On a missing grant or unknown kind, restore access or a compatible worker before starting. On a lost commit reply or exhausted job, compare the dispatch row with the job by `args->>'invitation_id'`. Preserve pending rows and discarded jobs for [operator review](../../../internal/platform/jobs/README.md#detect-and-repair-stalled-work). Stop new admissions if needed. Keep migrations and compatible readers through recovery.
