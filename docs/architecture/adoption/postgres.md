# PostgreSQL waits and replay in Invitations

AD03 probed [6614b72](https://github.com/Dankosik/go-zero-backend-template/tree/6614b72bf9bebf88f03dae2b873a8a11919440de) (observations below refer to that commit), where account and team waits before invitation writes can exhaust request budgets. Reuse shared [PostgreSQL helpers](../../decisions/011-postgres.md) ([`platform/postgres`](../../../internal/platform/postgres/README.md), [Invitations checks](../../../tests/data.md#durable-invitations)); keep SQL, deadlines, errors and replay policy per owner.

At `6614b72`, [bearer.go](https://github.com/Dankosik/go-zero-backend-template/blob/6614b72bf9bebf88f03dae2b873a8a11919440de/tests/adoption/invitations/internal/svc/bearer.go) (account) and [membership.go](https://github.com/Dankosik/go-zero-backend-template/blob/6614b72bf9bebf88f03dae2b873a8a11919440de/tests/adoption/invitations/internal/svc/membership.go) (membership) used implicit request-context pool checkout. For earlier refusal, bound both acquires, release before the next checkout and separate source failure from denied access (no optimal limit established).

## One occupied connection

macOS arm64, Go 1.27.5, Docker 29.8.2, PostgreSQL 18.7; temporary `-race` probe of mounted Bearer `POST` against release writer with authorization schema (individual runs; no HTTPS or durable replay).

| Occupied at | Parent budget (ms) | Wait (ms) | HTTP | New `app.invitation` rows |
| --- | --- | --- | --- | --- |
| Account | 1500 | 150.6 | 201 | 1 |
| Account | 90, expired waiting | 90.4 | 504 `timeout` | 0 |
| Membership | 1500 | 151.0 | 201 | 1 |
| Membership | 90, expired waiting | 89.7 | 504 `timeout` | 0 |
| Write | 1500 | 51.0 | 503 `dependency_unavailable` | 0 |
| Write | 625, still live | 22.7 | 504 `timeout` | 0 |
| Write | 90, expired before entry | No checkout | 504 `timeout` | 0 |

Both authorization failures preceded body reads; no failure opened a transaction or returned ID/`Location`. At 625 ms, caller + commit reserves left ≤25 ms (including authorization wait); expired writer returned in `<1 ms`. `app.invitations` and `app.request_receipt` stayed empty; post-release pools held `0` acquired/`1` idle. Fresh authorized `POST`s with new keys returned 201 every time, matching ID, team, account and email.

## Replay handoff

Original lookup compared intent before fetching the ID for object authorization, risking disclosure on mismatch. [Invitations](../../../examples/invitations/internal/svc/replay.go) now runs: validate saved response & ID → check creation & object access → compare versioned address (losing inserts check winners identically). [Booking](../../../examples/booking/) checks both requested and original rooms before comparison (reservation stores decision). Recover only under original identity, key and input; reconcile missing/unreadable history before retrying and preserve applied SQL/decisions during [repair](../../operations/release.md#rollback-and-repair).
