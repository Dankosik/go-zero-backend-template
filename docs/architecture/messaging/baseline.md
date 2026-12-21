# Stage 3 baseline and research evidence

[Stage 4 guide](README.md) · [Plan](implementation.md) · [Release evidence](verification.md)

This is a historical review of [Stage 3 at 7ec8983](https://github.com/Dankosik/go-zero-backend-template/tree/7ec898353506cc06cb8ac57628cb5d6c722da682) after [PR 67](https://github.com/Dankosik/go-zero-backend-template/pull/67). It ran no new builds, tests or infrastructure. The [follow-up review](review.md) checked [acce010](https://github.com/Dankosik/go-zero-backend-template/tree/acce010ff8c87b23e080a10f87dd35b835c7f685) after [PR 84](https://github.com/Dankosik/go-zero-backend-template/pull/84) changed verification routing. The Stage 3 runtime, migration runner and HTTP error mapping remained unchanged at that revision.

For current behavior, use the [service examples](../../../tests/adoption/testdata/messaging/services/), [source ownership decision](../../decisions/003-distribution.md) and [repository checks](verification.md#b-repository-ci).

The review distinguished four evidence levels.

* **Implemented** means present in the pinned source.
* **Accepted** means selected in a decision or owner contract.
* **Observed** means a prior report described an experiment within its stated limits.
* **Proposed** describes the design or a check still to run at that revision. See the [qualification record](qualification.md) for subsequent observations.

## Reuse the installed path

| Existing asset | What it provides | Boundary to preserve |
| --- | --- | --- |
| [Root module](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/go.mod) | Go 1.27.5, go-zero 1.11.0, pgx 5.13.0, Goose 3.30.2 and protobuf-go 1.36.12 | One module, concrete clients and native transactions |
| [Local runtime](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/foundation.md) | Strict REST, unary zrpc, health, admission, logx and ordered shutdown | Keep ordinary services autonomous |
| [Notes repository](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/tests/adoption/testdata/notes/services/notes/internal/repository/rename.go) | Bounded acquire, Read Committed, unique intent, later statement for the winning row, input comparison, revision guard, explicit commit, abort vs unknown, fresh bounded rollback | Extend the winner with InsertTx. Keep Notes-specific constraints and error mapping local |
| [Data profile](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/011-postgres.md) | Per-service database, verified target, migration executable, ordered history, owner verification and package checks | Stage 3 has application and migration logins. Add worker access explicitly |
| [Command inventory](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/009-repository.md) and [build boundary](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/010-build.md) | Primary and additional commands, transitive import checks and independent image contexts | Separate API and worker images, keep tools outside serving images |

At the baseline, the worker used a ticker. River, JetStream, worker logins, event bindings, quarantine and retained job readers were still proposed. Notes was a test fixture. It supplied neither Orders authorization nor the full replay contract.

## Version and evidence ledger

The reviewed [technology register](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/technology.md#jobs-and-delivery) targeted PostgreSQL 18.7, [River OSS 0.51.2](https://github.com/riverqueue/river/releases/tag/v0.51.2) with matching [riverpgxv5](https://github.com/riverqueue/river/tree/v0.51.2/riverdriver/riverpgxv5), [NATS Server 2.15.4](https://github.com/nats-io/nats-server/releases/tag/v2.15.4), [nats.go 1.56.0](https://github.com/nats-io/nats.go/tree/v1.56.0/jetstream) and a deployment-owned NATS CLI 0.5.2. Check the [current tools](../../development/README.md) before repeating an experiment.

* [Local Data qualification](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/tests/data.md#local-qualification) recorded 54 required cases at `c5a44c3` on macOS arm64 with a local Linux engine.
* The original review saw [main-integrity succeed](https://github.com/Dankosik/go-zero-backend-template/actions/runs/50618895704) and the [PR run](https://github.com/Dankosik/go-zero-backend-template/actions/runs/50618856793) still in progress. This is a historical observation. Recheck the exact tested tree, attempt and profile. A main push verifies integrity under the [workflow policy](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/.github/workflows/README.md).
* [Disposable probes](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/technology.md#disposable-probes) observed zero drafts and jobs after rollback and one of each on a repeated winning insert. A relay killed after PubAck left a running job. A replacement completed attempt two with one stored message inside a 90-second duplicate window. The 1-second job timeout and 2-second rescue threshold were experimental. They do not establish deployment defaults, production role separation or replicated durability.
* The consumer exercise rolled back one receipt, omitted an ACK after a commit and applied once. It did not kill a real consumer on a second database. An older open transaction blocked the Watermill SQL 4.1.5 reader while River progressed. Both approaches demonstrated recovery in their examples. See the [earlier evidence](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/evidence.md) for the separate NATS 2.15.3 fixture.
* A synthetic peer outage produced 32 saved replies after 64 failures without another peer call. One route breaker experiment admitted only two of 32 follow-ups. A traceparent probe showed limited propagation and a 404 trace exposed request data. See the [subsequent process observations](qualification.md) and [telemetry requirements](operations.md) for the remaining checks.

## Research questions carried forward

These studies informed the review. Distinguish modeled scenarios, documented production incidents and measurements on this template.

| Study | Question that the implementation must answer |
| --- | --- |
| [Transactional Outbox](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/transactional-outbox.md) | What survives when the relay disappears between broker acceptance and saved publication progress? |
| [Transactional Inbox](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/transactional-inbox.md) | What lets another replica distinguish a committed effect from a missed delivery after loss of ACK? |
| [Request idempotency](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/request-idempotency.md) | How can a caller recover the saved decision after edits, permission changes and a lost response? |
| [Retry with backoff](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/retry-with-backoff.md) | Who owns retries and how much timely useful work remains after attempts multiply? |
| [Dead-letter handling](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/dead-letter-handling.md) | Who has the full message, authority and deadline to repair it after automatic attempts end? |
| [Graceful shutdown](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/graceful-shutdown.md) | Who can admit, finish and reclaim work when a replacement overtakes a retiring instance? |
| [Timeout budget](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/timeout-budget.md) | How much time survives queueing and child calls for commit, cleanup and a reply? |
| [Bulkhead](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/bulkhead.md) | Which shared bottleneck can still prevent a saved replay? |
| [Optimistic locking](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/optimistic-locking.md) | Which revision check prevents the intended conflict and which authority controls price? |
| [Saga choreography](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/saga-choreography.md) | Which owner can resolve an uncertain payment and authorize release of the matching reservation? |
| [Circuit breaker](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/circuit-breaker.md), [distributed lock](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/distributed-lock.md) and [cache-aside](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/cache-aside.md) | Can a failed peer block local work, an expired owner still act or a stale display authorize a write? |

## First reachable integration failures

| Reproduction from source inspection | Consequence | Smallest change to qualify |
| --- | --- | --- |
| Create River tables in empty `app` before running Stage 3 | History initialization refuses the nonempty schema | [Initialize and admit history before River DDL](postgres.md) |
| Use `orders_worker` with Stage 3 NewPool | Connection configuration requires `orders_app` | [Verify the worker login separately](postgres.md#validate-the-selected-roles) |
| Kill a claimant on its last attempt before Work | Rescue can discard a job that never executed | [Retain and reconcile before retry](jobs.md) |
| Kill the last consumer delivery and lose the advisory | Pending can reach zero with a missing effect | [Compare retained messages with durable outcomes](recovery.md) |
| Copy Quotes readiness and stop Catalog | Saved replays lose their route | [Keep the local capability reachable](draft.md) |
| Add event schemas under `api/events` | Stage 3 Buf inputs omitted them and contract reporting treated events as inapplicable | [Verify event generation and retained inputs](contracts.md#first-wire-fixture) |
| Use the Stage 3 worker smoke probe for a relay | It expected ticks instead of a durable outcome | [Verify the command's effect and stop behavior](verification.md#command-independence) |
