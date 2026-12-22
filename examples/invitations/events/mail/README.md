# Send an invitation email from an event

[Invitations events](../README.md) · [Transactional mail](../../../../internal/platform/mail/README.md) · [Transactional Inbox](../../../../internal/platform/inbox/README.md) · [Invitations RPC](../../rpc/README.md)

Use this variant when a separate mail service sends the invitation email after receiving `invitations.created.v1` from JetStream. The event contains only `invitation_id`; neither recipient email addresses nor user tokens cross the broker or land in `app.inbox`, `app.inbox_quarantine`, or `app.mail_deliveries`.

## What each process owns

1. **Migrations ([`cmd/migrate`](cmd/migrate/main.go)):** provisions the separate `mail` database with `roles=worker` (`mail_worker`), applies River migrations before [`00001_inbox.sql`](migrations/00001_inbox.sql), [`00002_river.sql`](migrations/00002_river.sql), and [`00003_mail_deliveries.sql`](migrations/00003_mail_deliveries.sql), and checks [`verify.sql`](verify.sql).
2. **Subscriber ([`cmd/subscriber`](cmd/subscriber/main.go)):** binds the pre-provisioned durable `MAIL_INVITATION_CREATED` (`invitations.created.v1`, `logical_consumer = mail.invitation_created`) with narrow `mail_sub` credentials. It makes **no network calls** to `Invitations` or the mail provider: in one PostgreSQL transaction it records `app.inbox` and calls `mailenqueue.RecordTx` with `delivery_key = "invitation:" + invitation_id` and `send_by = ce-time + 24h`, then sends `DoubleAck` only after commit. A repeated `event_id` is suppressed by `app.inbox`; a different `event_id` for the same `delivery_key` is deduplicated after verifying matching `(source_kind, source_id, template_name, template_version)` or quarantined on mismatch; conflicting content under the same `event_id` is captured in `app.inbox_quarantine` before `Term`.
3. **Mail worker ([`cmd/worker`](cmd/worker/main.go)):** consumes River queue `mail` (`mail_send_v1`) with **no NATS credentials**. Before locking `app.mail_deliveries` in `Tx 1`, it calls `InvitationsMailService.GetInvitationMailData` over `ServiceOnly` mTLS (`peer.ConnectWorkerTLS`, no user JWT or Keycloak dependency) to read the current `email` and revocation status outside any SQL transaction. If `Invitations` is unavailable, `app.mail_deliveries` stays `retryable` (`mail_source_unavailable`, `uncertain_since IS NULL`) while River retries up to `send_by`. If the invitation was revoked or deleted before an uncertain send, the worker cancels `app.mail_deliveries` (`revoked` / `not_found`) and completes the River job without contacting the provider.

## Avoid double enqueue

Choose one mail owner per product. When using the event-driven mail service, run `examples/invitations/events/cmd/api` and `examples/invitations/events/cmd/worker` against the `invitations` database (verified free of `app.mail_deliveries` by [`events/verify.sql`](../verify.sql)), and do not deploy the local [`examples/invitations/jobs`](../../jobs/README.md) producer or worker. Keep the local `jobs/` path self-contained without NATS when one application owns both invitations and email delivery.

## Recovery boundary (P2.5)

* **Event replay / redrive (`outbox/repair`, `inbox/reconcile`, `inbox/redrive`):** recovers only enqueueing into `app.mail_deliveries` (`subscriber.Match` checks `app.inbox` plus the matching `app.mail_deliveries` row). Redriving an event never bypasses `UNIQUE (delivery_key)` and never re-sends an already tracked delivery.
* **Mail retry / reconciliation (`app.mail_deliveries` + `mail_send_v1`):** never touches NATS or `app.inbox`. Safe `JobRetryTx` applies only when `uncertain_since IS NULL`, `status IN ('pending', 'retryable')`, and `clock_timestamp() < send_by`. Any `needs_reconciliation` or `uncertain_since IS NOT NULL` row requires provider inspection under `delivery_id` before any new authorized send.

## Check locally

With Docker and the repository toolchain, run from the repository root:

```sh
just tools
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -count=1 -race -tags=integration -run '^TestInvitationEventMailDelivery$' ./examples/invitations/integration
go test -count=1 -race -tags=integration -run '^TestInvitationEventMailAdoption$' ./tests/adoption
```
