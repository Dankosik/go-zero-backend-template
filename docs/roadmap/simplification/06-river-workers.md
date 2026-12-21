# S06 — Register mixed River workers in ordinary Go

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** Local jobs and Outbox publication can share an owner database and recover after leader replacement without a generated registry. Local work must still start with NATS unavailable.

**Requires.** No prior task for registry design. [S03](03-command-inventory.md) supplies role and one-shot command selection for the integrated example. Coordinate shared SQL with [S05](05-data-and-cache.md) and publishing behavior with [S07](07-event-delivery.md). Start from the [Messaging guide](../../architecture/messaging/README.md) and [leadership rules](../../architecture/messaging/jobs.md#three-failures-to-reproduce).

## Work

- Trace `dev/templates/registry.go.tmpl`, `durable.go.tmpl`, `river.sql` and `dev/generator/workers.go` into `internal/platform/jobs/client.go`. Registration currently distinguishes executing a queue from knowing its retained types for maintenance. Preserve that distinction, including supported aliases and compatible retention settings.
- Replace generated registry assembly with explicit application wiring. Keep actual job types and authorization with the owner. Reuse the existing River integration and transaction handle. A local executor must not need broker credentials or accidentally fetch publication work.
- Supply concrete owner SQL and grants for the exercised roles. Avoid duplicating an existing migration fixture. Keep worker-only owners valid and one-shot reconciliation separate from long-running executors.
- In `tests/adoption/worker_recovery_test.go`, replace export, `add-worker` and string edits to worker source with real test processes using the same registration as the example. Follow [the existing rehearsal](../../../tests/messaging.md) and preserve its observations.

**Decision.** Use the simplest registration arrangement that keeps every eligible maintenance leader capable of rescuing all retained types. Restricting fetches alone cannot guarantee that. Explain how a product adds a new kind while older work remains. Avoid a new registry generator or scheduler.

**Starting check.** With the [Messaging prerequisites](../../../tests/messaging.md#reproduce-a-failure), start from `go test -tags messaging -count=1 -timeout=15m -run '^TestWorkerRecovery$' ./tests/adoption`. Check the expected named result. A filter that matches no tests proves nothing.

## Acceptance

1. Commit a future local job before introducing the relay. Keep the same database, retain a publication and start local processing with NATS down. Observe one committed local effect. The publication remains recoverable.
2. Interrupt a running claimant with attempts left. Observe leadership turn over in PostgreSQL and the job recover. Verify both job kinds with each eligible leader. An unrecognized retained kind or incomplete required callback blocks unsafe startup.
3. Restore the broker and verify the original publication identity at JetStream and the job outcome in PostgreSQL. Check that the local effect was not repeated. Preserve the refusal of an invalid one-shot executor.
4. Re-run the equivalent of `TestWorkerRecovery` and `TestBrokerlessExpiryRecovery`. Keep the actual assertions in the messaging inventory. Record any artificial timing intervention separately from real recovery latency.

**Handoff.** Give [S07](07-event-delivery.md) the executable boundaries and SQL and [S09](09-repository-checks.md) the surviving case names. [S10](10-remove-generator.md) can retire the registry and worker templates once those consumers are independent.
