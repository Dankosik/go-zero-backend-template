# PostgreSQL waits and replay in Invitations

AD03 examined [6614b72](https://github.com/Dankosik/go-zero-backend-template/tree/6614b72bf9bebf88f03dae2b873a8a11919440de). All observations below refer to that revision. An administrator submits an invitation. Waiting for the account and team can consume the whole request budget before the writer starts.

**Decision.** Reuse the existing [PostgreSQL helpers](../../decisions/011-postgres.md). Changes to late handoff, rollback lifetime or ambiguous commit classification belong there. Keep each operation's SQL, deadlines, public errors and replay policy with its owner.

The [account](https://github.com/Dankosik/go-zero-backend-template/blob/6614b72bf9bebf88f03dae2b873a8a11919440de/tests/adoption/invitations/internal/svc/bearer.go) and [membership](https://github.com/Dankosik/go-zero-backend-template/blob/6614b72bf9bebf88f03dae2b873a8a11919440de/tests/adoption/invitations/internal/svc/membership.go) queries both use implicit pool checkout with the request context. If the service needs an earlier refusal, use bounded acquisition for both, release before the next checkout and keep source failure distinct from denied access. The measurements below establish no optimal wait limit.

## What the helpers cover

* [OperationContext](../../../internal/platform/local/config.go) ends at the earlier of the operation cap and the parent deadline minus 50 ms. [Acquire](../../../internal/platform/postgres/pool.go) bounds just the checkout, checks cancellation before and after it and releases a late lease. The caller releases every successful lease. Session limits of 75 ms for locks and 250 ms for statements do not bound pool waits.
* [Commit](../../../internal/platform/postgres/transaction.go) checks the context before dispatch. It classifies that rejection, a commit returning rollback, a driver-confirmed safe retry, serialization failure (`40001`) and deadlock (`40P01`) as aborted. Other commit errors are unknown. Both classifications retain the cause. Check unknown before deadline errors. The helper never repeats work.
* Rollback uses a fresh 100 ms timeout independent of parent cancellation. Arrange it on every uncommitted exit, including panic. A cleanup attempt cannot establish whether a lost commit reply hid a successful write.

## Where callers differ

All three writers select Read Committed. Invitations and Notes cap reads at 450 ms, writes at 1350 ms and checkout at 50 ms. Both subtract 550 ms from the operation deadline for work, set local lock and statement limits to 650 and 750 ms, and check work cancellation before committing on the longer operation context.

**[Invitations release writer](https://github.com/Dankosik/go-zero-backend-template/blob/6614b72bf9bebf88f03dae2b873a8a11919440de/tests/adoption/invitations/internal/svc/postgres.go).** Return an ID only on success. Roll back, release, then report phase, outcome, sanitized cause, duration and pool state. [Diagnostics](../../../tests/adoption/invitations/internal/svc/diagnostics.go) distinguish lock contention (`55P03`, unavailable), query cancellation (`57014`, timeout) and uniqueness (`23505`, query failure). Startup checks column types and nullability. Startup and readiness check writable target, read projection and insert grants. The separate Bearer exercise checks trust, membership locking rights, accounts, joined invitations and receipt lookup on readiness.

**[Notes rename](../../../tests/adoption/testdata/notes/services/notes/cmd/notes/rename.go).** A replay returns a saved revision without another commit. A stale revision is a conflict. [Notes](../../../tests/adoption/testdata/notes/services/notes/cmd/notes/notes.go) logs phases and pool state while leased. Rollback precedes release. Command errors `55P03` and `57014` both signal unavailability. At commit Notes recognizes a specific `23514` error naming the `note_confirmed` constraint on `app.note` as an abort. Startup and readiness repeat type, projection, grant and writable checks independently of the optional cache.

**[Orders draft](../../../tests/adoption/testdata/messaging/services/orders/internal/repository/draft.go).** The [Catalog call](../../../tests/adoption/testdata/messaging/services/orders/internal/logic/draft.go) leaves 900 ms for completion. Pool checkout, work and commit share the request context. Local limits are 650 and 800 ms. Orders checks admission before inserting. Commit checks cancellation. The draft elects the winner and the same transaction owes a publication, expiry job and receipt.

The pool transaction releases its lease on completion. Save ignores deferred rollback errors and emits no equivalent phase log. Orders maps aborted commit to unavailable and unknown to reconciliation. [Startup and readiness](../../../tests/adoption/testdata/messaging/services/orders/internal/svc/servicecontext.go) exercise the replay lookup including its keys. An unavailable catalog must still allow replay.

## One occupied connection

On macOS arm64 with Go 1.27.5, Docker 29.8.2 and PostgreSQL 18.7, a temporary race-enabled test exercised the mounted Bearer POST. These are individual observations. The probe used the release writer with the authorization schema present solely to isolate waits. It did not exercise HTTPS or durable replay.

| Occupied at | Parent budget (ms) | Checkout wait (ms) | HTTP result | New rows in `app.invitation` |
| --- | --- | --- | --- | --- |
| Account | 1500 | 150.6 | 201 | 1 |
| Account | 90, expired while waiting | 90.4 | 504 `timeout` | 0 |
| Membership | 1500 | 151.0 | 201 | 1 |
| Membership | 90, expired while waiting | 89.7 | 504 `timeout` | 0 |
| Write | 1500 | 51.0 | 503 `dependency_unavailable` | 0 |
| Write | 625, still live | 22.7 | 504 `timeout` | 0 |
| Write | 90, expired before entry | No checkout | 504 `timeout` | 0 |

Both authorization failures preceded body reads. No failed request began a transaction or returned an ID or Location. With 625 ms, the caller and commit reserves left at most 25 ms for all work, including time already spent authorizing. The expired writer returned in under 1 ms. The two other tables, `app.invitations` and `app.request_receipt`, stayed empty. After release each pool had zero acquired and one idle connection. A fresh authorized POST with a new key returned 201 in every case. The observer matched the returned ID, team, account and email.

To repeat the experiment on the baseline in a disposable checkout, use the following controls.

1. Start [newSite](https://github.com/Dankosik/go-zero-backend-template/blob/6614b72bf9bebf88f03dae2b873a8a11919440de/tests/adoption/invitations/internal/handler/authorization_test.go) under the `messaging` tag. Apply the single release table migration directly as the observer in this disposable database only. Use a fresh warmed `invitations_app` pool per case with `MaxConns=1`. Supply that pool and `Invitations.Create` to the Bearer constructor.
2. Use a signed valid POST with the indicated server-side deadline and a response recorder on the mounted handler. In a pgx acquire tracer take the idle slot with `AcquireAllIdle` immediately before checkout 1, 2 or 3. Release after 150 ms. Measure start to end of the targeted acquisition and trace SQL to confirm the stage. For the expired writer instead hold the slot at the create callback until the parent expires, invoke Create and then release.
3. Join the release, inspect pool statistics, count all three tables through the independent admin session, then send the fresh POST over loopback. Reset disposable rows between cases. Remove the temporary test and database. The retained [budget](../../../tests/adoption/invitations/internal/app/postgres_test.go) and [rollback](../../../tests/adoption/testdata/notes/services/notes/cmd/notes/rename_test.go) probes passed through [Data](../../../tests/data.md), including expiration after insert, session reuse, panic and ambiguous outcomes.

## Replay handoff

[Lookup](../../../internal/platform/idempotency/receipt.go) scans the whole receipt, then calls `Match` with only the comparison version and intent. A mismatch discards the receipt before the caller can see the saved ID. SaveTx follows that same lookup after losing the unique insert. An early mismatch would reveal a decision even after object access was revoked.

The [Invitations exercise](https://github.com/Dankosik/go-zero-backend-template/blob/6614b72bf9bebf88f03dae2b873a8a11919440de/tests/adoption/invitations/internal/handler/authorization_test.go) defers comparison on the initial lookup, after a failed dependency and on a concurrent winner. Route all three through one resolver. Validate the saved response and ID, check current creation and object access, then compare the versioned address exactly. Use the existing transaction for a losing insert. Deny hidden results for both matching and changed input. Only an authorized caller can recover the original 201 and Location or see 422. [Booking](../../../tests/adoption/testdata/booking/internal/handler/reservations.go) locks staff rights and checks both requested and original rooms before comparison. The reservation itself stores the decision.

Keep scope, actor IDs, intent equality, schema and retention with each owner. On lost commit acknowledgement return `500 outcome_unknown` without a provisional ID. Recover only with the original identity, key and input under a verified replay contract. Stop and reconcile missing or unreadable history before repeating an effect. Preserve applied SQL and existing decisions during [repair](../../operations/release.md#rollback-and-repair).

On the baseline, the selected [Data](../../../tests/data.md) run passed 28 named cases including subtests. The replay run passed 22 under the race detector. Neither run skipped a selected case. After preparing the Data tools, reproduce those checks with

```sh
go test -count=1 -tags=data -timeout 15m -run '^TestInvitations$|^TestData$/^(bootstrap|roles|rollback)$' ./tests/integration
go test -count=1 -race -p=1 -tags messaging \
  -run '^(TestProtectedInvitation|TestLostInvitationReply|TestInvitationReadiness|TestInvitationWinner|TestBookingAuthorization|TestBookingContention)$' \
  ./tests/adoption/invitations/internal/handler ./tests/adoption/testdata/booking
```
