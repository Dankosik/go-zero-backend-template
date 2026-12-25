# Send an invitation email locally

Use this variant when one application sends invitation emails after [creating an invitation](../internal/svc/postgres.go) without a broker. One invitation maps to one `delivery_key` (`invitation:<id>`) in `app.mail_deliveries` and one `mail_send_v1` River job in the `mail` queue with a 24-hour `send_by` deadline. Shared `Tx 1`/`Tx 2` state transitions, `dedupe_scope` (`provider|normalized_base_url|account_id`, secret-free), `request_sha256` (wire payload incl. `From`/effective `ReplyTo`), `active_attempt_id`/`provider_message_id` fencing, 22-hour `Idempotency-Key = delivery_id` replay, and `needs_reconciliation` rules live in [transactional mail](../../../internal/platform/mail/README.md).

## Setup and wiring

1. **Fresh install:** keep [base migrations](../migrations/) and [00003_river.sql](migrations/00003_river.sql) in separate directories. Run [cmd/migrate](cmd/migrate/main.go) from `examples/invitations` with [separate logins](../../../internal/platform/postgres/README.md#select-and-add-a-worker) to apply native River migrations before Goose SQL and verify [../verify.sql](../verify.sql) and [verify.sql](verify.sql).
2. **API:** copy [cmd/api](cmd/api/main.go), [producer](producer/enqueue.go), [jobs/enqueue](../../../internal/platform/jobs/enqueue/), and [mail/enqueue](../../../internal/platform/mail/enqueue/). Startup and readiness verify insert grants. Only the winning transaction inserts `app.mail_deliveries` and `mail_send_v1`; any error rolls back invitation, receipt, and mail obligation together. Links neither transport nor templates.
3. **Worker:** configure [worker.yaml](cmd/worker/worker.yaml) (`invitations_worker` login, `BaseURL`, non-secret `AccountID`, `APIKeyFile`, optional `CAFile`, `From`, optional `ReplyTo`) and supervise [cmd/worker](cmd/worker/main.go). Passes [prepare.CheckSourceAccess](prepare/prepare.go) and [prepare.Prepare](prepare/prepare.go) to [resendworker.Local](../../../internal/platform/mail/resendworker/worker.go) ([jobs.MainWith](../../../internal/platform/jobs/command.go)); custom `jobs.Registry` callers can use [mailworker.Worker](../../../internal/platform/mail/worker/worker.go) directly. Reads `email` and `access_revoked` via `app.invitation_mail_source` (`FOR SHARE`, no direct `app.invitations` grants), renders immutable [v1 text/HTML templates](prepare/templates/), and enforces `clock_timestamp() < send_by`.
4. **Recovery:** run one-shot [mail-recover](cmd/mail-recover/main.go) backed by [mailrecover](../../../internal/platform/mail/recover/README.md) and `app.mail_delivery_recovery` (shares [prepare](prepare/prepare.go) without `go-zero/core/proc`).

## Upgrade from legacy `app.invitation_dispatch`

Never edit an applied `00003_river.sql` (`app.invitation_dispatch` / `invitation_dispatch_v1`) in place (the template retains only the current schema for fresh copies). Roll forward in three steps:

1. **Additive (`00004_mail_deliveries.sql`):** create `app.mail_deliveries`, `app.invitation_mail_source`, and grants; keep `app.invitation_dispatch` and `app.dispatch_access` intact during cutover.
2. **Decoder compatibility:** prevent `jobs.Run` `ErrUnknownKind` via a transition handler or `jobs.RegisterMaintenance` for `invitation_dispatch_v1` until open jobs finish and history is archived/purged.
3. **Cutover, backfill, and drop (`00005`):** switch API writes to `mail_send_v1`. Backfill preserving `send_by = prepare_by`, excluding `cancelled_at IS NOT NULL` and `prepare_by <= now()`, enqueuing `mail_send_v1` only for `ON CONFLICT DO NOTHING RETURNING delivery_id` rows:
   - No external send wired after `prepared_at`: backfill `cancelled_at IS NULL AND prepare_by > now()` idempotently with `delivery_key = 'invitation:' || invitation_id`.
   - External send wired after `prepared_at`: freeze `invitation_dispatch_v1` and backfill only `prepared_at IS NULL AND cancelled_at IS NULL AND prepare_by > now()`.
   - Drop `app.dispatch_access` and `app.invitation_dispatch` in `00005` only after zero `invitation_dispatch_v1` rows remain.

## Check recovery locally

With Docker, run from the repository root:

```sh
go test -count=1 -race -tags=integration -run '^(TestInvitationDispatch|TestInvitationMailRecovery|TestInboxRedriveDoesNotResumeUncertainMail)$' ./examples/invitations/integration
```

| Test | Coverage |
| --- | --- |
| [TestInvitationObligations](../../../tests/adoption/invitations_delivery_test.go) | Standalone copied API/worker build, commit-loss replay, local TLS fixture |
| [TestInvitationDispatch](../integration/recovery_test.go) | Rollback, duplicate keys, pre-/post-uncertain revocation, `send_by`/window expiry during lock waits & prep, `422`/`429`/`401`/`409`, lost replies inside/beyond window, restart with changed `From`/`ReplyTo`/server/account scope or rotated API key, zero-window escalation, crashed `Tx 1`, payload drift, `active_attempt_id` fencing, exhausted retries surviving cleanup |
| [TestInvitationMailRecovery](../integration/mail_recovery_test.go) | `cmd/mail-recover`, read-only `VerifyDelivery`, `retry_idempotent` inside 22h, `dispatching`+`discarded` fencing, pre-commit abort, lost `COMMIT` (`ErrOutcomeUnknown`), concurrent operators, `running` workers, late confirmations |
| [TestInboxRedriveDoesNotResumeUncertainMail](../integration/inbox_mail_boundary_test.go) | Inbox redelivery/redrive never resumes or duplicates uncertain mail |

Live Resend acceptance and receipt at an approved test address remain separate deployment checks.
