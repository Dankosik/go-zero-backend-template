# Verification plan

[Service scenarios](../services/README.md) · [CI design](../.github/workflows/README.md) · [Operations](../docs/operations/README.md)

A guarantee needs a failure that would expose a bad implementation and a positive control that still works. Verify persisted state and what the next caller observes. A successful status alone cannot prove reliable delivery.

Run [the implemented local checks](foundation.md) for the go-zero slice. The full matrix below also describes future durable services.

## Test ownership

The [Messaging checks](messaging.md) exercise [acceptance boundaries](../docs/architecture/messaging/ownership.md) from request to delivery and repair. Check the [qualification record](../docs/architecture/messaging/qualification.md) for measured coverage before drawing release conclusions.

The [data checks](data.md) run outside ordinary unit tests. They create a fresh product from committed inputs and use an isolated loopback network. Missing Docker, omitted required tests and skipped cases fail the full template check.

| Location | Scope | Example |
| --- | --- | --- |
| Beside the Go package | Business rules, adapters, deterministic clocks, concurrency and leak checks | A changed price prevents a new write. A saved draft replays independently. |
| `tests/contract` | Mounted HTTP, loopback RPC and event compatibility | Authorization precedence, malformed input, cancellation, limits and stable problem codes. |
| `tests/integration` | Actual database, broker and cache behavior | Simultaneous inserts, non-owner role denial, cache timeout and broker confirmation. |
| `tests/e2e` | Interactions between independent images | A confirmed order produces one durable notification request. |
| `tests/resilience` | Fault injection and recovery | Stop a process after commit but before ACK. Restart and inspect the ledger. [Slow one workload and measure timely replies for its neighbor](../docs/patterns/research/bulkhead.md#what-would-demonstrate-isolation). |
| `tests/compatibility` | Release transitions and rollback | Read old persisted jobs and events through a mixed-version deployment. |

Use [testkit](../internal/platform/testkit/README.md) for shared fixtures and assertions. Keep each service's decisive invariants with that service. Per-package unit tests must run without Docker. Name filters, skipped dependencies and build tags must be visible in results.

## Minimum failure matrix

| Intervention | Evidence to inspect |
| --- | --- |
| Reject an unauthorized malformed request | No business code runs and no prior result is exposed. Verify rejection before reading an announced body. |
| Send duplicate JSON keys, unknown fields, a second document or an oversized chunked body | Stable error and zero side effects. Include a valid request exactly at the limit. |
| [Fail Catalog repeatedly and replay a saved draft](../docs/patterns/research/circuit-breaker.md#what-would-demonstrate-isolation) | Replay still reaches the local lookup. New orders fail within the dependency budget. |
| Race two equal requests and a conflicting request | One draft and one publication obligation. Equal requests recover the original result. Conflicting input never replaces it. |
| Drop the commit reply after a real write | Retry with the same key recovers committed state. Also test a confirmed rollback. |
| Roll back the producer or fail enqueue | Neither draft nor job survives. With a successful commit and offline broker both survive. |
| Stop the relay after PubAck and before completion | Retry with the same event ID. Verify a duplicate beyond the broker window still applies once locally. |
| Crash a consumer before commit, then after commit before ACK | First case rolls back and applies on retry. Second case skips the already committed effect. |
| Exhaust retries on a malformed message | A visible recoverable record survives and authorized redrive keeps the original identity. |
| [Lose a provider response after successful payment](../docs/patterns/research/saga-choreography.md#a-successful-charge-with-no-answer) | Resolve through the existing provider reference. No second charge and no premature stock release. |
| Pause Valkey or the telemetry collector | Bound waiting, preserve authoritative outcomes and recover after restart. Repeat on Redis before advertising compatibility. |
| Send synthetic secret markers through failures, including 404, overload and RPC errors | No raw marker in logs, traces, metrics, problem responses or uploaded evidence. Inspect source output before collection. |
| Change River maintenance leader with old job kinds outstanding | Recovery still recognizes every kind. Exhausted and cancelled obligations survive automatic cleanup until explicit disposition. |
| [Delay a former owner’s write](../docs/patterns/research/distributed-lock.md#how-to-test-the-handoff) when a service uses a lease across systems | After confirmed handoff the resource rejects the old grant and accepts a valid write from the successor. Repeat after resource failover. |
| Restore independent stores with outstanding work | Fence effects, reconcile gaps and verify one local result across the [supported window](../docs/decisions/007-release.md). |
| Delay a draft across process boundaries | Verify trace links, one ingest path per signal, actionable backlog alert delivery and resolution under the [production reference](../docs/technology.md#observability). |
| [Resume a list after deleting the boundary item](../docs/patterns/research/cursor-pagination.md#how-to-challenge-the-promise) | The next tied item remains reachable through another gateway. For a promised snapshot, compare all IDs and values with one read at the original revision. |
| Exercise exported signals | Use a disposable Collector file sink for count, traceparent and marker assertions. Verify first delivery shares the trace, retries link to it and Grafana navigates both ways on the complete profile. |
| Replay changed event bytes or metadata under one identity | Refuse a second effect and retain the evidence in quarantine. Verify a missing advisory cannot hide an unresolved final delivery. |
| [Drain a process with active work](../docs/patterns/research/graceful-shutdown.md#how-to-challenge-the-handoff) | Stop admission first, join or leave work recoverable, then release dependencies. |

## Developer and release checks

`just check`, `just test` and `just foundation` cover local work. [Repository acceptance](repository.md) describes `just pr BASE_SHA`, compatibility fixtures, image probes and the independent product run. Later stages add `just integration`, `just e2e` and `just resilience`.

Create a clean product and exercise the real generated binary. Add a component after editing business code. Repeat the operation, force a conflict and verify that failed updates leave the original checkout untouched. Ensure removed modules leave no runtime prerequisite and a product contains no demo-only service, fixture or credential.
