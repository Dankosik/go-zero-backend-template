# Messaging process rehearsals

Run from the root of a clean template checkout with the [repository toolchain](../../docs/development/README.md), a local Docker daemon and a writable temporary directory outside the checkout. The exporter reads committed assets. Rehearse a committed revision to keep the tested services and exported platform in sync.

```sh
just tools
bash dev/tools.sh messaging
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -count=1 -tags=messaging -v ./tests/e2e
```

Each case exports a fresh product and builds independent host executables. [TestGeneratedReadiness](generated_readiness_test.go) starts generated APIs with Maths absent, starts and stops Maths, then checks recovery on the same APIs. It covers remote Double with and without idempotency, local Double with a custom peer, and loss of required PostgreSQL access. It needs no broker.

The shop cases add Solo and [install disposable services](../adoption/messaging.go). Buf regenerates Catalog and event bindings under the product module. The [database fixture](../fixtures/pgtest/cluster.go) starts PostgreSQL 18.7 in Docker, publishes a random loopback port and provisions separate Orders and Audit databases. Orders has application and worker logins. Audit has a worker login. Both use a separate migrator. The [broker fixture](../fixtures/broker/server.go) starts a single file-backed JetStream server and provisions two durable subscriptions. The service processes receive only their own settings and credentials.

## What to inspect

| Case | Intervention and decisive observations |
| --- | --- |
| [TestMessagingReadiness](messaging_readiness_test.go) | Start Orders with Catalog stopped and an empty receipt table. Revoke read access to a replay filter column. The API login can still ping PostgreSQL, but readiness fails and a new process refuses startup. Restore access and verify readiness on the original process. Check the worker and Audit grants separately. |
| [TestMessagingDraftDelivery](messaging_test.go) | Stop JetStream, force enqueue to fail and observe a rollback. Race equal requests on two API processes. Hold the winning PostgreSQL reply at COMMIT and wait for independent evidence of the decision before dropping it. Expect 500 `outcome_unknown` and a successful replay. Verify one saved result, one publication and a separate expiry check. Stop Catalog. Orders stays ready, rejects another caller and replays the buyer's exact 201 response. A fresh intent fails within budget. Recheck the draft, receipt and both jobs. |
| [TestMessagingShutdown](messaging_shutdown_test.go) | Interrupt startup and work. Stop a relay before publishing and replace it. Hold a committed Audit reply across SIGTERM while another worker starts. Recover the unacknowledged delivery. Occupy both durable slots and kill Audit before COMMIT on the final attempt. Verify rollback, successful delivery of the other message and independent capture of the original bytes. |
| [TestMessagingPressure](pressure_test.go) | Exercise [admission and recovery](../../docs/architecture/messaging/operations.md) with two API processes, a constrained stream, filesystem and WAL samples, and a Solo neighbor. Stop capacity samples and require new writes to fail while replay stays available. With fresh samples, deny a status write on one replica and verify a new receipt and publication job through a separate connection. |

The delivery rehearsal arms a test-only marker before starting the relay. The marker fires after PubAck and before River completion. After SIGKILL the test verifies the unfinished job and original stream entry. It ages only the abandoned claim's `attempted_at` by two minutes to exercise rescue. River elects the replacement leader and retries the persisted job. Elapsed test time cannot establish the real rescue interval.

The subscriber fault holds the database reply while a separate connection confirms the receipt and audit entry. The test kills Audit before ACK, observes redelivery, republishes after the stream's duplicate window and starts a second logical subscriber. A PostgreSQL sequence counts attempted audit inserts even across rollback. The test compares the originating HTTP trace with the saved job, first stream entry and Audit intake log. It requires distinct spans and rejects the client-supplied trace ID. The final Solo request runs with both stores stopped.

The shutdown rehearsal starts a replacement relay with publication permission revoked. The job must remain retryable and the stream empty until an authorized worker takes over. While the Audit COMMIT reply remains withheld, the old process must admit no new work and report an uncertain outcome. The test accepts either a completed drain or go-zero's bounded forced exit, records which occurred and requires a clean drain of the replacement.

A second pull client fills JetStream's outstanding delivery limit. Audit fetches one message at a time. Its local processing loop has no prefetch queue. Reconciliation checks retained evidence for the final attempt independently of subscriber progress.

## Evidence limits

Credentials, trusted test principals, process markers and database barriers stay in the disposable run. The tests inspect application output and HTTP responses for synthetic secrets. Local trace IDs demonstrate correlation without an external collector. These runs cover single-host processes with disposable storage. Image qualification, replicated durability, trace export, alert delivery and production recovery times need their [own evidence](../../docs/architecture/messaging/verification.md).
