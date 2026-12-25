# Messaging process rehearsals

Requires [toolchain](../../docs/development/README.md), local Docker and writable temp dir (repo root):

```sh
just tools
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -race -count=1 -tags=integration -v ./tests/e2e
go test -race -count=1 -tags=integration -run '^TestProjectionContinuation$' ./examples/messaging/projection/integration
```

The second command runs the [Projection continuation test](../../examples/messaging/projection/integration/continuation_test.go) (denied follow-up enqueue rolls back the subscriber tx).

**Topology:** [Lab](messaging_lab_test.go) compiles independent host binaries from [messaging examples](../../examples/messaging/), [Standalone](../../examples/standalone/), [Catalog fixture](../../examples/messaging/integration/cmd/catalog/) (wraps [Catalog RPC](../../examples/rpc/catalog/) to count/pause) and [Orders test commands](../../examples/messaging/orders/integration/cmd/) ([contract tests](../contract/) cover brokerless RPC outage). [DB fixture](../fixtures/pgtest/cluster.go) runs PG `18.7` on a random loopback port with isolated Orders (app+worker) and Audit (worker) DBs + separate migrators; [broker fixture](../fixtures/broker/server.go) runs one file-backed JetStream server with 2 durables. Each process gets only its own config/creds.

## What to inspect

| Case | Decisive checks |
| --- | --- |
| [`TestWorkerAndRecoveryConfiguration`](recovery_commands_test.go) | Both config loaders read identical PG/JetStream settings (no Docker/NATS). |
| [`TestOrdersShutdown`](messaging_shutdown_test.go) | Bad profile refusal, failed-bind unwind; `COMMIT` held across `TERM`/`INT` (rejects new work on open conn, closes listener, completes `201`, cleans sessions, ordered logs); kill post-commit -> replacement replays 1 receipt + 1 draft. |
| [`TestMessagingProcesses`](messaging_processes_test.go) | Missing/unreadable/bad config; replay with Catalog down; drain Orders mid-lookup; 4 drafts match River jobs, stream bytes, Inbox receipts, Audit rows; reconciliation leaves 0 pending. |
| [`TestReceiptReplay`](receipt_test.go) | Revoke operation col, race equal/conflicting keys, cancel waiter, drop winning `COMMIT`; independent conns check 1 effect + scoped reply. |
| [`TestPublicationDecisions`](publication_test.go) | 2-route producer + subscriber with required follow-up; rollback, offline-broker commit, bad-binding refusal, bytes in both streams. |
| [`TestRecoveryCommands`](recovery_commands_test.go) | Audit reconcile/redrive + Orders repair interrupted pre-commit and post-reply-loss; output matches durable rows; approvals redacted. |
| [`TestMessagingReadiness`](messaging_readiness_test.go) | Empty-table probe; revoke `INSERT` (replay works, write fails, restore); Catalog down + revoke replay filter col (ping passes, readiness/replay fail, replacement refuses startup; restore recovers original); separate worker/Audit grants. |
| [`TestMessagingDraftDelivery`](messaging_test.go) | Offline JetStream rollback; 2-API race + dropped `COMMIT` (`500 outcome_unknown` -> `201`); post-`PubAck` relay kill + rescue; Audit kill post-commit/pre-ACK, redelivery, post-dedup-window republish, 2nd subscriber; Catalog down (Orders ready, rejects other caller, replays `201`, fails new intent in budget); Standalone runs with both stores stopped. |
| [`TestMessagingShutdown`](messaging_shutdown_test.go) | Startup/work interrupt; stop relay pre-publish + unauthorized replacement (revoked publish keeps job retryable & stream empty until authorized takeover); Audit kill pre-`COMMIT` (redelivery); withheld commit reply across `SIGTERM` while replacement starts (old admits no new work, reports uncertain outcome); fill both durable slots + kill Audit pre-`COMMIT` on final attempt (rollback, other msg delivered, original bytes captured). |
| [`TestMessagingPressure`](pressure_test.go) | [Admission/recovery](../../docs/architecture/messaging/operations.md) across 2 APIs, constrained stream, FS/WAL samples, Standalone; stale samples block writes while keeping replay; denied status write on 1 replica still commits receipt + job. |

## Harness caveats and limits

* **2-min `attempted_at` aging:** Delivery arms a post-`PubAck`/pre-completion marker, `SIGKILL`s relay and ages only the abandoned claim's `attempted_at` by 2 minutes to trigger River rescue (wall time ≠ real rescue interval).
* **Sequence count & trace rejection:** A PG sequence counts attempted Audit inserts across rollbacks; trace checks link HTTP trace across job, first stream entry and Audit log with distinct spans and reject client-supplied trace IDs.
* **Drain-or-forced-exit acceptance:** With Audit `COMMIT` withheld across `SIGTERM`, shutdown accepts either completed drain or go-zero's bounded forced exit (recording which) and requires clean drain of the replacement.
* **1-message pull / no prefetch:** A 2nd pull client fills JetStream's outstanding delivery limit; Audit fetches 1 message at a time with no prefetch queue; reconciliation verifies retained evidence for the final attempt independently of subscriber progress.
* **Limits:** Synthetic creds/principals/markers/barriers stay in-run; stdout/stderr and HTTP replies are scanned for secret markers; local traces correlate without a Collector. Single-host disposable runs do not qualify images, replicated durability, export, alerts or prod recovery times ([qualification](../../docs/architecture/messaging/qualification.md), [test boundaries](../README.md#test-ownership)).
