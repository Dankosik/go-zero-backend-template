# Send an invitation email locally

Use this variant when one application sends an invitation email after [creating an invitation](../internal/svc/postgres.go) without introducing a broker. One invitation ID maps to one `delivery_key` (`invitation:<id>`) in `app.mail_deliveries` and one `mail_send_v1` River job in the `mail` queue. The send deadline is 24 hours after creation.

1. Keep the [base migrations](../migrations/) and [00003_river.sql](migrations/00003_river.sql) in their own directories. Run the [Jobs migrator](cmd/migrate/main.go) from `examples/invitations` with [separate logins](../../../internal/platform/postgres/README.md#select-and-add-a-worker). It applies native River migrations before dependent Goose SQL and checks both the [base schema](../verify.sql) and [mail delivery grants](verify.sql).
2. Take [the API command](cmd/api/main.go), [producer](producer/enqueue.go), [jobs/enqueue](../../../internal/platform/jobs/enqueue/) and [mail/enqueue](../../../internal/platform/mail/enqueue/). The API checks insert privileges on startup and readiness. Only the winning transaction inserts `app.mail_deliveries` and the `mail_send_v1` job. Any error rolls back the invitation, receipt and mail obligation together. The API links neither the mail transport nor templates.
3. Configure [worker.yaml](cmd/worker/worker.yaml) with the `invitations_worker` PostgreSQL login and the [Resend HTTPS settings](../../../internal/platform/mail/README.md) (`BaseURL`, `APIKeyFile`, optional `CAFile`, `From`). Deploy [the worker command](cmd/worker/main.go) under a supervisor. [jobs.MainWith](../../../internal/platform/jobs/command.go) opens the pool, configures the stop budget and starts [the mail worker](worker/worker.go).

The worker reads `email` and `access_revoked` through `app.invitation_mail_source` (`FOR SHARE`) without direct grants on `app.invitations`. In `Tx 1` it rechecks revocation and `send_by`, renders immutable [v1 text and HTML templates](worker/templates/), stores `request_sha256` and `active_attempt_id`, and commits before calling Resend over HTTPS with `Idempotency-Key = delivery_id`. In `Tx 2` it verifies `active_attempt_id`, saves `provider_message_id` and completes the River job atomically. Lost replies retry safely inside Resend's 22-hour budget when payload hashes match, and escalate to `needs_reconciliation` outside that window, on revocation after an uncertain attempt, or on a zero-window transport.

## Check recovery locally

With local Docker, run from the repository root:

```sh
go test -count=1 -race -tags=integration -run '^TestInvitationDispatch$' ./examples/invitations/integration
```

[TestInvitationObligations](../../../tests/adoption/invitations_delivery_test.go) builds the API and worker in a standalone copied module, exercises commit-loss replay and delivers the email to a local TLS provider fixture. [TestInvitationDispatch](../integration/recovery_test.go) exercises rollback, duplicate keys, revocation before and after uncertain attempts, expiry, `422`/`429`/`401`/`409` responses, lost replies inside and beyond the idempotency window, zero-window transport escalation, crashed `Tx 1`, payload drift, `active_attempt_id` fencing and exhausted retries surviving cleanup. Live Resend acceptance and receipt at an approved test address remain separate deployment checks.
