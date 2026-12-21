# S06 — Register mixed River workers in ordinary Go

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** Local jobs and Outbox publication can share an owner database and recover after leader replacement without a generated registry. Local work must still start with NATS unavailable.

## Current checks

Follow the [Messaging prerequisites](../../../tests/messaging.md#reproduce-a-failure) for [leader turnover](../../../tests/adoption/worker_recovery_test.go) and [brokerless expiry](../../../tests/adoption/testdata/messaging/services/orders/internal/expiryworker/recovery_test.go). Apply [worker grants](../../../internal/platform/postgres/README.md#select-and-add-a-worker) before enabling writes.

[Original task and baseline](https://github.com/Dankosik/go-zero-backend-template/blob/3beb9adac128105c42d15b5507f4b24c1a3def1a/docs/roadmap/simplification/06-river-workers.md)

## Acceptance

1. Commit a future local job before introducing the relay. Keep the same database, retain a publication and start local processing with NATS down. Observe one committed local effect. The publication remains recoverable.
2. Interrupt a running claimant with attempts left. Observe leadership turn over in PostgreSQL and the job recover. Verify both job kinds with each eligible leader. An unrecognized retained kind or incomplete required callback blocks unsafe startup.
3. Restore the broker and verify the original publication identity at JetStream and the job outcome in PostgreSQL. Check that the local effect was not repeated. Preserve the refusal of an invalid one-shot executor.
4. Re-run the equivalent of `TestWorkerRecovery` and `TestBrokerlessExpiryRecovery`. Keep the actual assertions in the messaging inventory. Record any artificial timing intervention separately from real recovery latency.
