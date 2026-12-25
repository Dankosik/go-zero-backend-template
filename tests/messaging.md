# Messaging checks

[Guide](../docs/architecture/messaging/README.md) · [Local results](../docs/architecture/messaging/qualification.md) · [Release decision](messaging-release.md)

With [dev tools](../dev/README.md), run `just test` (no Docker/DB/broker) or `just test-integration` (local Docker). Use a quiet host: an overloaded Docker engine causes PostgreSQL to miss transaction and startup deadlines.

## Reproduce a failure

Install tools and match [justfile](../justfile) in an isolated checkout with disposable storage (uses checked-in [source/bindings](../examples/messaging)). Do **not** set a global `-trimpath`: the broker fixture resolves config via source path and fails to start under `-trimpath`.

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
| Migration session ownership? | [Worker grants](messaging/database/database_test.go), [interrupted migration](messaging/database/migration_test.go), [data matrix](data.md) |
| Survives without a broker? | [Scheduled expiry](../examples/messaging/orders/integration/expiryworker/recovery_test.go) ([draft expiry](../examples/messaging/orders/README.md#draft-expiry)), [mixed jobs/publication](../examples/messaging/orders/README.md#publication-and-workers) |
| Safe sender/subscriber repeats? | [Orders](../examples/messaging/orders/README.md), [cancel race](../examples/messaging/orders/integration/handler/cancel_race_test.go), [wire](compatibility/events/), [job args](compatibility/jobs/), [transport](integration/jetstream/), [process rehearsals](e2e/README.md) |
| Did the transaction commit? | [Audit cancel/SQLSTATEs](../examples/messaging/audit/integration/consumer/transaction_test.go), [broker replies](resilience/subscriber_test.go), [Orders reply loss](../examples/messaging/orders/integration/handler/transaction_test.go), [Notes rollback/socket faults](data.md#atomic-edits) |
| Receipt & route reuse? | [Receipt replay](e2e/receipt_test.go), [publication routes/authz](e2e/publication_test.go) |
| Who resolves missing work? | [Last delivery](resilience/reconcile_test.go), [controlled redrive](../examples/messaging/audit/README.md#controlled-redrive), [revision gaps](../examples/messaging/projection/), [exhausted publications](../examples/messaging/orders/cmd/orders-repair/), [recovery commands](e2e/README.md) |
| Which roles can start? | [Worker privileges](messaging/database/database_test.go), [process probes](e2e/messaging_processes_test.go) |
| What must readers retain? | [Retained history](compatibility/messaging/README.md), [retiring a job kind](compatibility/jobs/README.md#retiring-a-job-kind), [restore](../docs/operations/restore.md), [handoff](../docs/operations/release.md) |

Synthetic actors and interruption points are fixture-only (product owns authz, intent equality, SQL, handlers, routing, worker grants, effect assertions); a ticker proves liveness only for disposable periodic work. Verify saved request/event, stream sequence, receipt, mutation count, ACK progress, rollback and redelivery on independent connections; measure unresolved-work age and catch-up completions; record tree, versions, intervention and control in [qualification](../docs/architecture/messaging/qualification.md) ([test boundaries](README.md#test-ownership)).
