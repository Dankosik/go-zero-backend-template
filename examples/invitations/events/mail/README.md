# Send an invitation email from an event

[Invitations events](../README.md) · [Transactional mail](../../../../internal/platform/mail/README.md) · [Transactional Inbox](../../../../internal/platform/inbox/README.md) · [Invitations RPC](../../rpc/README.md)

Use this variant when a separate mail service sends the invitation email after receiving `invitations.created.v1` from JetStream. The event contains only `invitation_id`; neither recipient email addresses nor user tokens cross the broker or land in `app.inbox`, `app.inbox_quarantine`, or `app.mail_deliveries`.

## What each process owns

1. Provision the separate database `mail` with `roles=worker`. Run the [migration command](cmd/migrate/main.go) from this directory. It applies River, the Inbox and mail tables, [recovery records](migrations/00004_recovery.sql) and the [verification queries](verify.sql). The migrator needs a direct connection. Give the worker login its own credentials.
2. **Subscriber ([`cmd/subscriber`](cmd/subscriber/main.go)):** binds the pre-provisioned durable `MAIL_INVITATION_CREATED` (`invitations.created.v1`, `logical_consumer = mail.invitation_created`) with narrow `mail_sub` credentials. It makes **no network calls** to `Invitations` or the mail provider: in one PostgreSQL transaction it records `app.inbox` and calls `mailenqueue.RecordTx` with `delivery_key = "invitation:" + invitation_id` and `send_by = ce-time + 24h`, then sends `DoubleAck` only after commit. A repeated `event_id` is suppressed by `app.inbox`; a different `event_id` for the same `delivery_key` is deduplicated after verifying matching `(source_kind, source_id, template_name, template_version)` or quarantined on mismatch; conflicting content under the same `event_id` is captured in `app.inbox_quarantine` before `Term`.
3. **Mail worker ([`cmd/worker`](cmd/worker/main.go)):** consumes River queue `mail` (`mail_send_v1`) with **no NATS credentials**. Before locking `app.mail_deliveries` in `Tx 1`, it calls `InvitationsMailService.GetInvitationMailData` over `ServiceOnly` mTLS (`peer.ConnectWorkerTLS`, no user JWT or Keycloak dependency) to read the current `email` and revocation status outside any SQL transaction. If `Invitations` is unavailable, `app.mail_deliveries` stays `retryable` (`mail_source_unavailable`, `uncertain_since IS NULL`) while River retries up to `send_by`. If the invitation was revoked or deleted before an uncertain send, the worker cancels `app.mail_deliveries` (`revoked` / `not_found`) and completes the River job without contacting the provider.

## Run the owner and the consumer

Start the [mail source](../cmd/mail-source/main.go) in Invitations with its own [configuration](../cmd/mail-source/source.yaml). It uses the owner's application login. Match the server certificate DNS name to the worker's `Source.ServerName` and the client certificate DNS name to an entry in `RPC.AllowedPeers`. Supply the server and client key pairs separately. The worker must have no access to the owner's database.

Build the processes from the product root after [copying the source](../../../../docs/development/README.md#record-an-event-for-another-service).

```sh
bin=$(mktemp -d)
events=examples/invitations/events
go build -o "$bin/mail-source" "./$events/cmd/mail-source"
go build -o "$bin/relay" "./$events/cmd/worker"
go build -o "$bin/mail-migrate" "./$events/mail/cmd/migrate"
go build -o "$bin/subscriber" "./$events/mail/cmd/subscriber"
go build -o "$bin/mail-worker" "./$events/mail/cmd/worker"
go build -o "$bin/inbox-redrive" "./$events/mail/cmd/inbox-redrive"
go build -o "$bin/mail-recover" "./$events/mail/cmd/mail-recover"
```

Use `-f` with each process's own settings. Deploy compatible consumers before enabling the event-producing API. Check the owner health RPC with the worker identity. An unavailable source prevents sending and allows a later retry. The remote decision reflects the owner's state at lookup time. A subsequent revocation can race the external send. The local variant checks its source with row locks until the attempt commits. Neither variant can retract an accepted email.

## Avoid double enqueue

Choose one mail owner per product. When using the event-driven mail service, run `examples/invitations/events/cmd/api` and `examples/invitations/events/cmd/worker` against the `invitations` database (verified free of `app.mail_deliveries` by [`events/verify.sql`](../verify.sql)), and do not deploy the local [`examples/invitations/jobs`](../../jobs/README.md) producer or worker. Keep the local `jobs/` path self-contained without NATS when one application owns both invitations and email delivery.

## Recovery boundary (P2.5)

- Use [inbox-redrive](cmd/inbox-redrive/main.go) for a quarantined event. Supply the mail worker login and an [Inbox decision](../../../../internal/platform/inbox/redrive/approval.go) under `Approval` including `Budget`, `AttemptID` and `Dependents`. Use the original logical consumer. The command uses the subscriber's own decoder and match function. Two different events about the same invitation must resolve to one delivery. Redrive cannot revive a stopped mail attempt.
- Use [mail-recover](cmd/mail-recover/main.go) for an existing delivery. Follow the [approval procedure](../../../../internal/platform/mail/recover/README.md). Provide `Postgres`, `Operator`, `ApprovalFile` and, for retries or reissue, the worker's `Source` and `WorkloadTLS`. The process checks the owner outside the write transaction, then compares the locked delivery with the approved state. The worker resolves the recipient again on dispatch. Inspection and replay of a committed decision do not require a live owner. Use separate sending and verification credentials when needed.

## Check locally

With Docker and the repository toolchain, run from the repository root:

```sh
just tools
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -count=1 -race -tags=integration -run '^Test(InvitationEventMailDelivery|InboxRedriveDoesNotResumeUncertainMail) ./examples/invitations/integration
go test -count=1 -race -tags=integration -run '^TestInvitationEventMailAdoption$' ./tests/adoption
```
 ./examples/invitations/integration
go test -count=1 -race -tags=integration -run '^TestInvitationEventMailAdoption$' ./tests/adoption
```
