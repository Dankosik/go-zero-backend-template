# Messaging process rehearsals

Run from the repository root with the [repository toolchain](../../docs/development/README.md), a local Docker daemon and a writable temporary directory. The server rehearsals compile the Go services directly. The separate legacy scaffold check reads committed assets.

```sh
bash dev/tools.sh messaging
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -count=1 -tags=messaging -run '^Test(OrdersShutdown|ReceiptReplay|PublicationDecisions|Messaging.*|RecoveryCommands|WorkerAndRecoveryConfiguration)$' ./tests/e2e
```

For the full package, install `just tools` and run `go test -count=1 -tags=messaging -v ./tests/e2e`. This includes [TestGeneratedReadiness](generated_readiness_test.go), which covers the existing scaffold with a remote and local operation.

[The messaging lab](messaging_lab_test.go) builds Standalone and the [Orders, Catalog and Audit commands](../adoption/testdata/messaging/services) directly. The [database fixture](../fixtures/pgtest/cluster.go) starts PostgreSQL in Docker and provisions separate owner databases and logins. The [broker fixture](../fixtures/broker/server.go) starts file-backed JetStream. Services receive only their own settings and credentials.

## What to inspect

| Case | Intervention and decisive observations |
| --- | --- |
| [TestOrdersShutdown](messaging_shutdown_test.go) | Stop Orders with the commit reply withheld. Check listener closure, the committed response, pool release and the last log entry. |
| [TestReceiptReplay](receipt_test.go) | Revoke only the operation column, race matching and conflicting requests, cancel a waiter and discard the winning commit reply. Verify the effect on another connection. |
| [TestPublicationDecisions](publication_test.go) | Commit multiple publications and a worker follow-up without the broker, reject incorrect bindings and verify the accepted bytes in both streams. |
| [TestMessagingReadiness](messaging_readiness_test.go) | Revoke access to the actual replay and relay columns. Check the API and worker startup paths and observe recovery after restoring permissions. |
| [TestMessagingDraftDelivery](messaging_test.go) | Stop JetStream, force enqueue to fail and observe a rollback. Race equal requests on two API processes. Hold the winning PostgreSQL reply at COMMIT and wait for independent evidence of the decision before dropping it. Expect 500 `outcome_unknown` and a successful replay. Verify one saved result, one publication and a separate expiry check. Stop Catalog. Orders stays ready, rejects another caller and replays the buyer's exact 201 response. A fresh intent fails within budget. Recheck the draft, receipt and both jobs. |
| [TestMessagingShutdown](messaging_shutdown_test.go) | Interrupt startup and work. Stop a relay before publishing and replace it. Hold a committed Audit reply across SIGTERM while another worker starts. Recover the unacknowledged delivery. Occupy both durable slots and kill Audit before COMMIT on the final attempt. Verify rollback, successful delivery of the other message and independent capture of the original bytes. |
| [TestMessagingPressure](pressure_test.go) | Exercise [admission and recovery](../../docs/architecture/messaging/operations.md) with two API processes, a constrained stream, filesystem and WAL samples, and a Solo neighbor. Stop capacity samples and require new writes to fail while replay stays available. With fresh samples, deny a status write on one replica and verify a new receipt and publication job through a separate connection. |

The delivery rehearsal arms a test-only marker before starting the relay. The marker fires after PubAck and before River completion. After SIGKILL the test verifies the unfinished job and original stream entry. It ages only the abandoned claim's `attempted_at` by two minutes to exercise rescue. River elects the replacement leader and retries the persisted job. Elapsed test time cannot establish the real rescue interval.

The subscriber fault holds the database reply while a separate connection confirms the receipt and audit entry. The test kills Audit before ACK, observes redelivery, republishes after the stream's duplicate window and starts a second logical subscriber. A PostgreSQL sequence counts attempted audit inserts even across rollback. The test compares the originating HTTP trace with the saved job, first stream entry and Audit intake log. It requires distinct spans and rejects the client-supplied trace ID. The final Solo request runs with both stores stopped.

The shutdown rehearsal starts a replacement relay with publication permission revoked. The job must remain retryable and the stream empty until an authorized worker takes over. While the Audit COMMIT reply remains withheld, the old process must admit no new work and report an uncertain outcome. The test accepts either a completed drain or go-zero's bounded forced exit, records which occurred and requires a clean drain of the replacement.

A second pull client fills JetStream's outstanding delivery limit. Audit fetches one message at a time. Its local processing loop has no prefetch queue. Reconciliation checks retained evidence for the final attempt independently of subscriber progress.

## Evidence limits

Credentials, trusted test principals, process markers and database barriers stay in the disposable run. The tests inspect application output and HTTP responses for synthetic secrets. Local trace IDs demonstrate correlation without an external collector. These runs cover single-host processes with disposable storage. Image qualification, replicated durability, trace export, alert delivery and production recovery times need their [own evidence](../../docs/architecture/messaging/verification.md).
