# Messaging checks

[Guide](../docs/architecture/messaging/README.md) · [Task checklist](../docs/architecture/messaging/tasks.md) · [Local results](../docs/architecture/messaging/qualification.md) · [Release decision](messaging-release.md)

From a committed template with the [locked development tools](../docs/development/README.md#set-up-the-tools), run `go test -count=1 ./...` for ordinary checks. They use no broker, database or container daemon. For disposable process and image checks enable local Docker and run `just messaging`. The recipe installs the pinned broker tools and checks the [required cases](../dev/policy/messaging-tests.txt). Use a quiet host. An overloaded Docker engine can make the database miss its transaction and startup deadlines.

## Reproduce a failure

For a focused run, install the same tools and use the Go settings from the [justfile](../justfile). The broker fixture uses the source path to locate its configuration, so a global `-trimpath` flag prevents startup. The processes use checked-in [source and bindings](adoption/testdata/messaging). Use an isolated checkout and disposable storage.

```sh
bash dev/tools.sh messaging
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -tags messaging -count=1 -p=1 -timeout=15m ./tests/messaging/database
go test -tags messaging -count=1 -timeout=15m ./tests/adoption/testdata/messaging/services/orders/internal/expiryworker
go test -tags messaging -count=1 -timeout=15m -run '^TestOrdersReplay$' ./tests/adoption/testdata/messaging/services/orders/internal/handler
go test -tags messaging -count=1 -timeout=15m -run '^TestMessaging(Readiness|DraftDelivery)$' ./tests/e2e
go test -tags messaging -count=1 -timeout=15m -run '^TestRetainedRiverHistory$' ./tests/compatibility/messaging
go test -tags messaging -count=1 -timeout=15m -run '^TestRecoveryCommands$' ./tests/e2e
```

| Question | Where to inspect |
| --- | --- |
| What does the migration session own? | [Worker access and grants](messaging/database/database_test.go), [interrupted migration](messaging/database/migration_test.go), [existing Data matrix](data.md) |
| What survives without a broker? | [Scheduled expiry across replacement](adoption/testdata/messaging/services/orders/internal/expiryworker/recovery_test.go), [mixed jobs and publication](adoption/worker_recovery_test.go) |
| What can a sender or subscriber repeat? | [Orders](adoption/testdata/messaging/services/orders/README.md), [wire](compatibility/events/), [job arguments](compatibility/jobs/), [transport](integration/jetstream/), [process rehearsal](e2e/) |
| Did the transaction commit? | [Audit cancellation and deferred SQLSTATEs](adoption/testdata/messaging/services/audit/internal/consumer/transaction_test.go), [broker responses](resilience/subscriber_test.go), [Orders reply loss and canceled receipt replay](adoption/testdata/messaging/services/orders/internal/handler/transaction_test.go), [Notes rollback and socket faults](data.md#atomic-edits) |
| How does a service reuse receipts and routes? | [Receipt replay after a lost commit reply](e2e/receipt_test.go), [publication routes and authorization](e2e/publication_test.go) |
| Who resolves missing work? | [Last delivery](resilience/reconcile_test.go), [redrive](adoption/testdata/messaging/services/audit/cmd/audit-redrive/), [revision gaps](adoption/testdata/messaging/services/projection/), [exhausted publications](adoption/testdata/messaging/services/orders/cmd/orders-repair/) |
| Which roles can start? | [Worker privileges](messaging/database/database_test.go), [image probes](integration/messaging_images_test.go) |
| What must a reader still understand? | [Retained history](compatibility/messaging/README.md), [restore responsibilities](../docs/operations/restore.md), [handoff](../docs/operations/release.md) |

`TestWorkerRecovery` adds a relay after committing scheduled work. It kills actual claimants, moves their attempt timestamps back to trigger rescue and observes succession in PostgreSQL. It verifies the original publication in JetStream and refusal of an unknown retained kind. The test does not measure production recovery latency.

[TestRetainedRiverHistory](compatibility/messaging/river_test.go) covers eight job states. An unsupported kind must prevent the worker from becoming leader. The test exercises worker retries, including a completed job awaiting cleanup, and a replacement leader that can execute the old kind. The deployment owner still needs to test the actual preceding executable.

[TestRecoveryCommands](e2e/recovery_commands_test.go) captures separate stdout and stderr from Audit reconciliation, Audit redrive and Orders repair. It withholds PostgreSQL replies at registration and commit, sends TERM and checks the durable result independently.

The shop schemas, actors and interruption points live only in disposable fixtures. The product owner supplies authorization, intent equality, SQL, handlers, routing, worker permissions and actual effect assertions. A ticker can prove liveness only for disposable periodic work.

Inspect the saved request and original event, the confirmed stream sequence, the subscriber receipt, actual mutation count and acknowledgement progress independently. Verify rollback and redelivery through a new connection. Measure the age of unresolved work and useful completions during catch-up. Record the tested tree, process versions, intervention and control in the [qualification record](../docs/architecture/messaging/qualification.md). A focused run cannot establish the complete inventory, hosted outcome or production limits.
