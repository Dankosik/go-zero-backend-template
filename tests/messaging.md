# Messaging checks

[Guide](../docs/architecture/messaging/README.md) · [Local results](../docs/architecture/messaging/qualification.md) · [Release decision](messaging-release.md)

With the [development tools](../dev/README.md), run `just test` for ordinary checks without a broker, database or container daemon. For disposable process checks enable local Docker and run `just test-integration`. Use a quiet host. An overloaded Docker engine can make the database miss its transaction and startup deadlines.

## Reproduce a failure

For a focused run, install the same tools and use the Go settings from the [justfile](../justfile). The broker fixture uses the source path to locate its configuration, so a global `-trimpath` flag prevents startup. The processes use checked-in [source and bindings](../examples/messaging). Use an isolated checkout and disposable storage.

```sh
just tools
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -tags=integration -count=1 -p=1 -timeout=15m ./tests/messaging/database
go test -tags=integration -count=1 -timeout=15m ./examples/messaging/orders/integration/expiryworker
go test -tags=integration -count=1 -timeout=15m -run '^TestOrdersReplay$' ./examples/messaging/orders/integration/handler
go test -tags=integration -count=1 -timeout=15m -run '^TestDraftCancelTransition$' ./examples/messaging/orders/integration/handler
go test -tags=integration -count=1 -timeout=15m -run '^TestMessaging(Readiness|DraftDelivery)$' ./tests/e2e
go test -tags=integration -count=1 -timeout=15m -run '^TestRetainedRiverHistory$' ./tests/compatibility/messaging
go test -tags=integration -count=1 -timeout=15m -run '^TestRecoveryCommands$' ./tests/e2e
```

| Question | Where to inspect |
| --- | --- |
| What does the migration session own? | [Worker access and grants](messaging/database/database_test.go), [interrupted migration](messaging/database/migration_test.go), [existing Data matrix](data.md) |
| What survives without a broker? | [Scheduled expiry across replacement](../examples/messaging/orders/integration/expiryworker/recovery_test.go), [mixed jobs and publication](../examples/messaging/integration/worker_recovery_test.go) |
| What can a sender or subscriber repeat? | [Orders](../examples/messaging/orders/README.md), [idempotent draft cancel race](../examples/messaging/orders/integration/handler/cancel_race_test.go), [wire](compatibility/events/), [job arguments](compatibility/jobs/), [transport](integration/jetstream/), [process rehearsal](e2e/) |
| Did the transaction commit? | [Audit cancellation and deferred SQLSTATEs](../examples/messaging/audit/integration/consumer/transaction_test.go), [broker responses](resilience/subscriber_test.go), [Orders reply loss and canceled receipt replay](../examples/messaging/orders/integration/handler/transaction_test.go), [Notes rollback and socket faults](data.md#atomic-edits) |
| How does a service reuse receipts and routes? | [Receipt replay after a lost commit reply](e2e/receipt_test.go), [publication routes and authorization](e2e/publication_test.go) |
| Who resolves missing work? | [Last delivery](resilience/reconcile_test.go), [redrive](../examples/messaging/audit/cmd/audit-redrive/), [revision gaps](../examples/messaging/projection/), [exhausted publications](../examples/messaging/orders/cmd/orders-repair/) |
| Which roles can start? | [Worker privileges](messaging/database/database_test.go), [process probes](e2e/messaging_processes_test.go) |
| What must a reader still understand? | [Retained history](compatibility/messaging/README.md), [restore responsibilities](../docs/operations/restore.md), [handoff](../docs/operations/release.md) |

`TestWorkerRecovery` adds a relay after committing scheduled work. It kills actual claimants, moves their attempt timestamps back to trigger rescue and observes succession in PostgreSQL. It verifies the original publication in JetStream and refusal of an unknown retained kind. The test does not measure production recovery latency.

[TestRetainedRiverHistory](compatibility/messaging/river_test.go) covers eight job states. An unsupported kind must prevent the worker from becoming leader. The test exercises worker retries, including a completed job awaiting cleanup, and a replacement leader that can execute the old kind. The deployment owner still needs to test the actual preceding executable.

[TestRecoveryCommands](e2e/recovery_commands_test.go) captures separate stdout and stderr from Audit reconciliation, Audit redrive and Orders repair. It withholds PostgreSQL replies at registration and commit, sends TERM and checks the durable result independently.

Synthetic actors and interruption points belong only in disposable fixtures. The product owner supplies authorization, intent equality, SQL, handlers, routing, worker permissions and actual effect assertions. A ticker can prove liveness only for disposable periodic work.

Inspect the saved request and original event, the confirmed stream sequence, the subscriber receipt, actual mutation count and acknowledgement progress independently. Verify rollback and redelivery through a new connection. Measure the age of unresolved work and useful completions during catch-up. Record the tested tree, process versions, intervention and control in the [qualification record](../docs/architecture/messaging/qualification.md). A focused run cannot establish all integration results, hosted outcome or production limits.
