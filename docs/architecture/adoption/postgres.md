# PostgreSQL waits and replay in Invitations

AD03 examined [6614b72](https://github.com/Dankosik/go-zero-backend-template/tree/6614b72bf9bebf88f03dae2b873a8a11919440de). All observations below refer to that revision. An administrator submits an invitation. Waiting for the account and team can consume the whole request budget before the writer starts.

**Decision.** Reuse the existing [PostgreSQL helpers](../../decisions/011-postgres.md). Changes to late handoff, rollback lifetime or ambiguous commit classification belong there. Keep each operation's SQL, deadlines, public errors and replay policy with its owner.

The [account](https://github.com/Dankosik/go-zero-backend-template/blob/6614b72bf9bebf88f03dae2b873a8a11919440de/tests/adoption/invitations/internal/svc/bearer.go) and [membership](https://github.com/Dankosik/go-zero-backend-template/blob/6614b72bf9bebf88f03dae2b873a8a11919440de/tests/adoption/invitations/internal/svc/membership.go) queries both use implicit pool checkout with the request context. If the service needs an earlier refusal, use bounded acquisition for both, release before the next checkout and keep source failure distinct from denied access. The measurements below establish no optimal wait limit.

## Applying the findings

Reserve time for commit as well as a reply. Include account and membership checks in the end-to-end budget. Verify the [current PostgreSQL implementation](../../../internal/platform/postgres/README.md) and [Invitations checks](../../../tests/data.md#durable-invitations) before choosing limits. Preserve a lost commit reply as an unknown outcome and recover by authorized replay.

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

## Replay handoff

The original lookup compared intent before returning the ID needed for object authorization. A mismatch could disclose a hidden decision. The [Invitations resolver](../../../examples/invitations/internal/svc/replay.go) must validate the saved response and ID, check current creation and object access, then compare the versioned address. A losing insert must check the winner under the same authorization rule. [Booking](../../../examples/booking/) checks rights to both requested and original rooms before comparison. The reservation itself stores the decision.

Recover only with the original identity, key and input under a verified replay contract. Stop and reconcile missing or unreadable history before repeating an effect. Preserve applied SQL and existing decisions during [repair](../../operations/release.md#rollback-and-repair).
