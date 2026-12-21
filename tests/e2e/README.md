# Messaging process rehearsals

Run from the repository root with the [repository toolchain](../../docs/development/README.md), a local Docker daemon and a writable temporary directory.

```sh
bash dev/tools.sh messaging
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -count=1 -tags=messaging -v ./tests/e2e
```

[The messaging lab](messaging_lab_test.go) builds independent host executables from the [messaging services](../adoption/testdata/messaging/services/) and [Standalone](../../services/standalone/). The commands use the checked-in Catalog and event bindings. The [service contract tests](../contract/) cover RPC outage and recovery without a broker.

The [database fixture](../fixtures/pgtest/cluster.go) starts PostgreSQL 18.7 in Docker, publishes a random loopback port and provisions separate Orders and Audit databases. Orders has application and worker logins. Audit has a worker login. Both use a separate migrator. The [broker fixture](../fixtures/broker/server.go) starts a single file-backed JetStream server and provisions two durable subscriptions. The service processes receive only their own settings and credentials.

## What to inspect

| Case | Intervention and decisive observations |
| --- | --- |
| [TestWorkerAndRecoveryConfiguration](recovery_commands_test.go) | Read the same PostgreSQL and JetStream settings with both configuration loaders. This case runs without Docker or NATS. |
| [TestOrdersShutdown](messaging_shutdown_test.go) | Refuse an invalid profile and unwind a failed bind. Hold a COMMIT reply across TERM and INT. Reject new work on an existing connection, verify listener closure and release the reply. Check the 201, session cleanup and final log order. Separately kill the old process after an independent connection sees the commit. The replacement returns the saved result with exactly one receipt and one draft. |
| [TestProtectedNotes](protected_test.go) | Use the [separate HTTPS fixture](../adoption/testdata/notes/cmd/protected/) and a disposable Notes database. Check startup failures, trust expiry and renewal, read grants, TERM during initialization and a held response past listener closure. |
| [TestReceiptReplay](receipt_test.go) | Revoke access to the operation column, race matching and conflicting requests, cancel a waiter and discard the winning COMMIT reply. Verify one effect and the scoped reply on independent connections. |
| [TestPublicationDecisions](publication_test.go) | Exercise a producer with two routes and a subscriber with a required follow-up. Force rollback, commit without a broker, reject incorrect bindings and verify the accepted bytes in both streams. |
| [TestRecoveryCommands](recovery_commands_test.go) | Run Audit reconciliation and redrive and Orders publication repair. Interrupt commands before commit and after losing a reply. Compare the command output with the durable records and check that private approval details stay out of diagnostics. |
| [TestMessagingReadiness](messaging_readiness_test.go) | Probe an empty receipt table. Revoke INSERT, replay a saved response, refuse a fresh command, restore the grant and write. Stop Catalog. Revoke a replay filter column while ping still succeeds. Readiness and replay fail and a replacement refuses startup. Restore access and replay on the original process. Check worker and Audit grants separately. |
| [TestMessagingDraftDelivery](messaging_test.go) | Stop JetStream, force enqueue to fail and observe a rollback. Race equal requests on two API processes. Hold the winning PostgreSQL reply at COMMIT and wait for independent evidence of the decision before dropping it. Expect 500 `outcome_unknown` and a successful replay. Verify one saved result, one publication and a separate expiry check. Stop Catalog. Orders stays ready, rejects another caller and replays the buyer's exact 201 response. A fresh intent fails within budget. Recheck the draft, receipt and both jobs. |
| [TestMessagingShutdown](messaging_shutdown_test.go) | Interrupt startup and work. Stop a relay before publishing and replace it. Kill Audit before COMMIT and check that JetStream redelivers the same entry. Hold the committed reply across SIGTERM while another worker starts. Recover the unacknowledged delivery. Occupy both durable slots and kill Audit before COMMIT on a final attempt. Verify rollback, successful delivery of the other message and independent capture of the original bytes. |
| [TestMessagingPressure](pressure_test.go) | Exercise [admission and recovery](../../docs/architecture/messaging/operations.md) with two API processes, a constrained stream, filesystem and WAL samples, and Standalone. Stop capacity samples and require new writes to fail while replay stays available. With fresh samples, deny a status write on one replica and verify a new receipt and publication job through a separate connection. |

The delivery rehearsal arms a test-only marker before starting the relay. The marker fires after PubAck and before River completion. After SIGKILL the test verifies the unfinished job and original stream entry. It ages only the abandoned claim's `attempted_at` by two minutes to exercise rescue. River elects the replacement leader and retries the persisted job. Elapsed test time cannot establish the real rescue interval.

The subscriber fault holds the database reply while a separate connection confirms the receipt and audit entry. The test kills Audit before ACK, observes redelivery, republishes after the stream's duplicate window and starts a second logical subscriber. A PostgreSQL sequence counts attempted audit inserts even across rollback. The test compares the originating HTTP trace with the saved job, first stream entry and Audit intake log. It requires distinct spans and rejects the client-supplied trace ID. The final Standalone request runs with both stores stopped.

The shutdown rehearsal starts a replacement relay with publication permission revoked. The job must remain retryable and the stream empty until an authorized worker takes over. While the Audit COMMIT reply remains withheld, the old process must admit no new work and report an uncertain outcome. The test accepts either a completed drain or go-zero's bounded forced exit, records which occurred and requires a clean drain of the replacement.

A second pull client fills JetStream's outstanding delivery limit. Audit fetches one message at a time. Its local processing loop has no prefetch queue. Reconciliation checks retained evidence for the final attempt independently of subscriber progress.

## Image checks

Run `go test -count=1 -tags=messaging -run '^TestMessagingSmokeImages$' ./tests/integration` separately. The [image check](../integration/messaging_images_test.go) compiles the five shop executables for the local Docker engine and packages them on the pinned runtime from the [service Dockerfile](../../build/Dockerfile). It stages the configuration, migrations and broker resources in a temporary directory. The regular smoke probes verify startup refusals, the configured roles, accepted drafts, publication bytes, the Audit receipt and effect, and a completed reconciliation pass. The independent [Projection test](../adoption/testdata/messaging/services/projection/continuation_test.go) denies a required follow-up enqueue and checks the whole subscriber transaction rolls back.

## Evidence limits

Credentials, trusted test principals, process markers and database barriers stay in the disposable run. The tests inspect application output and HTTP responses for synthetic secrets. Local trace IDs demonstrate correlation without an external collector. These runs cover single-host processes with disposable storage. Image qualification, replicated durability, trace export, alert delivery and production recovery times need their [own evidence](../../docs/architecture/messaging/verification.md).
