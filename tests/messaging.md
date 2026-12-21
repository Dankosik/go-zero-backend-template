# Messaging checks

[Guide](../docs/architecture/messaging/README.md) · [Task checklist](../docs/architecture/messaging/tasks.md) · [Local results](../docs/architecture/messaging/qualification.md) · [Release decision](messaging-release.md)

From a committed template with the [locked development tools](../docs/development/README.md#set-up-the-tools), run `go test -count=1 ./...` for ordinary checks. They use no broker, database or container daemon. For disposable process and image checks enable local Docker and run `just messaging`. The recipe installs the pinned generators and broker tools, then checks the [required cases](../dev/policy/messaging-tests.txt). Use a quiet host. An overloaded Docker engine can make the database miss its transaction and startup deadlines.

## Reproduce a failure

For a focused run, install the same tools and use the Go settings from the [justfile](../justfile). The broker fixture uses the source path to locate its configuration, so a global `-trimpath` flag prevents startup. The adoption tests export the committed code. Commit the selected change in an isolated branch before comparing generated products.

```sh
just tools
bash dev/tools.sh messaging
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -tags messaging -count=1 -p=1 -timeout=15m ./tests/messaging/database
go test -tags messaging -count=1 -timeout=15m ./tests/adoption/testdata/messaging/services/orders/internal/expiryworker
go test -tags messaging -count=1 -timeout=15m -run '^TestOrdersReplay$' ./tests/adoption/testdata/messaging/services/orders/internal/handler
go test -tags messaging -count=1 -timeout=15m -run '^TestMessaging(Readiness|DraftDelivery)$' ./tests/e2e
```

| Question | Where to inspect |
| --- | --- |
| What does the migration session own? | [Worker access and grants](messaging/database/database_test.go), [interrupted migration](messaging/database/migration_test.go), [existing Data matrix](data.md) |
| What survives without a broker? | [Scheduled expiry across replacement](adoption/testdata/messaging/services/orders/internal/expiryworker/recovery_test.go), [exported local jobs and publication](adoption/worker_recovery_test.go) |
| Did the transaction commit? | [Audit cancellation and deferred SQLSTATEs](adoption/testdata/messaging/services/audit/internal/consumer/transaction_test.go), [Orders reply loss and canceled receipt replay](adoption/testdata/messaging/services/orders/internal/handler/transaction_test.go), [Notes rollback and socket faults](data.md#atomic-edits) |
| What can a sender or subscriber repeat? | [Orders](adoption/testdata/messaging/services/orders/README.md), [wire](compatibility/events/), [job arguments](compatibility/jobs/), [transport](integration/jetstream/), [process rehearsal](e2e/) |
| Who resolves missing work? | [Last delivery](resilience/reconcile_test.go), [redrive](adoption/testdata/messaging/services/audit/cmd/audit-redrive/), [revision gaps](adoption/testdata/messaging/services/projection/), [exhausted publications](adoption/testdata/messaging/services/orders/cmd/orders-repair/) |
| Can the product stand alone? | [Fresh products](adoption/messaging_products_test.go), [import and login denials](adoption/messaging_boundaries_test.go), [image probes](integration/messaging_images_test.go), [edited products](adoption/component_test.go) |
| Is recovery still safe after a release? | [Mixed readers](compatibility/messaging/README.md), [staggered restore](../docs/operations/restore.md) and [offline evidence](../docs/operations/release.md) |

`TestWorkerRecovery` adds a relay after committing scheduled work. It kills actual claimants, moves their attempt timestamps back two minutes to trigger rescue and observes succession in PostgreSQL. It verifies the original publication in JetStream and checks both commands refuse an unknown retained kind. This tests recovery behavior without measuring the production recovery interval.

Run `go test -tags messaging -count=1 -run '^TestRecoveryCommands$' ./tests/e2e` to capture separate stdout and stderr from Audit reconciliation, Audit redrive and Orders repair. The check withholds PostgreSQL replies at registration and commit, sends TERM and checks the durable result independently.

The shop schemas, actors and interruption points live only in disposable fixtures. Fresh products install editable scaffolds. The owner supplies authorization, intent equality, SQL, handlers, routing, worker permissions and actual effect assertions. A generated durable smoke test refuses to pass until that owner supplies the probe. A ticker can prove liveness only for disposable periodic work.

Inspect the saved request and original event, the confirmed stream sequence, the subscriber receipt, actual mutation count and acknowledgement progress independently. Verify rollback and redelivery through a new connection. Measure the age of unresolved work and useful completions during catch-up. Record the tested tree, process versions, intervention and control in the [qualification record](../docs/architecture/messaging/qualification.md). A focused run cannot establish the complete inventory, hosted outcome or production limits.
