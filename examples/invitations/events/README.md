# Publish an invitation to downstream services

Use this variant when another service reacts to a created invitation. [invitation_created.proto](api/events/invitations/events/v1/invitation_created.proto) carries only the invitation UUID (never recipient emails or user tokens). [contract/created.go](contract/created.go) fixes source, type, schema, revision 1, and subject `invitations.created.v1` on stream `INVITATIONS`. Pre-provision the stream, restricted publisher, read-only recovery identities, and durable pull consumers (`AUDIT_INVITATION_CREATED`, `MAIL_INVITATION_CREATED`) with the [deployment owner](../../../deploy/nats/README.md) before enabling writers.

## Shared `InvitationCreated` v1 contract

[contract/created.go](contract/created.go) owns `EncodeCreated`, `DecodeCreated`, and `DecodePublication` so producer, consumers, and repair enforce one boundary without leaking Invitations rules into generic Inbox:

- `DecodeCreated`: enforces revision 1, canonical non-nil invitation UUID, proto3 payload matching `ce-subject`, and non-zero `OccurredAt`; distinguishes unknown `ce-type` (`event.ErrUnsupported`) from malformed payloads (`event.ErrInvalid`); tolerates additive proto3 fields.
- Consumers: [Audit](audit/audit.go) records `(logical_consumer, event_id, invitation_id)` in `app.invitation_created`; [Event Mail](mail/subscriber/subscriber.go) derives `delivery_key = "invitation:" + invitation_id` and `send_by = occurred_at + 24h`, deduplicating distinct `event_id`s only on matching spec.
- Repair: [repair/repair.go](repair/repair.go) validates stored outbox args via `contract.DecodePublication` and the 32-byte `app.outbox_publication` binding so `invitations_worker` needs no access to `app.invitations` or emails.

## End-to-end flow

Shared outbox enqueue/relay/repair mechanics live in [Transactional Outbox](../../../internal/platform/outbox/README.md) and the [jobs compatibility rehearsal](../../../tests/compatibility/jobs/README.md).

1. **API acceptance:** copy [cmd/api](cmd/api/main.go), [producer](producer/writer.go), contract/generated package, and platform `event`, `jobs/enqueue`, `outbox/record` (adjust module imports and [buf.gen.yaml](buf.gen.yaml)). Run [cmd/migrate](cmd/migrate/main.go) from `examples/invitations` with app + worker logins to apply [base migrations](../migrations/), [00003_river.sql](migrations/00003_river.sql), and [00004_publication_repair.sql](migrations/00004_publication_repair.sql), verifying [verify.sql](verify.sql) and [../verify.sql](../verify.sql) in one read-only tx (`app.mail_deliveries` absent to prevent double-enqueue; `app.publication_repair` constraints/grants valid). Wire the producer into [app.Run](../internal/app/server.go) (no broker); winning tx commits UUIDv7 event ID, job, and binding together (roll back on error; recover uncertain writes with the same authorized request).
2. **Broker confirmation:** run [cmd/worker](cmd/worker/main.go) ([worker/relay.go](worker/relay.go)) with worker pool and [JetStream](../../../internal/platform/jetstream/README.md) `Publish` (keep both open until worker returns). Checks startup read access and per-attempt binding/destination; PubAck supplies stream and positive sequence.
3. **Publication repair ([`cmd/publication-repair`](cmd/publication-repair/main.go)):** resolves `discarded`/`cancelled` `publish_event_v1` jobs. Run with one `-f /path/to/repair.yaml` ([repair.yaml](cmd/publication-repair/repair.yaml): `invitations_worker` PostgreSQL + read-only JetStream recovery `_INBOX.invitations_recovery`) and a private JSON approval file (`0600`/`0400`: fresh `approval_id`, `actor == Operator`, reason, expected `job_id`, `event_id`, `state`, `attempt`). Uses [recovery](../../../internal/platform/recovery/command.go) ([approval](../../../internal/platform/recovery/approval.go)) and [outbox/repair](../../../internal/platform/outbox/repair/repair.go), journaling accepted actions in `app.publication_repair` ([publication_repair_test.go](../integration/publication_repair_test.go)).
   - Start with `action: "inspect"` (`first_seq`, `last_seq`, `stream_created_at`, `accepted_seq`, `confirmed_metadata`, `history_complete`).
   - `retry` and `dispose` require `dependent_outcome` and a fresh `approval_id`, recheck evidence, and return `eligible_for_retry = false` on success. `retry` requires `inspect` with `eligible_for_retry = true` (complete history, zero current/prior acceptance); monitor relay post-`retry`, retain journal/stopped job post-`dispose`.
4. **Audit & Mail subscribers:** for Audit, add [audit/00004_invitations.sql](audit/00004_invitations.sql) to [Audit DB](../../messaging/audit/migrations/) and wire [audit/audit.go](audit/audit.go) into [Inbox](../../../internal/platform/inbox/README.md) (check grants pre-pull, stable logical consumer/generation, commit receipt+row pre-ACK, preserve conflicts). For event-driven email, run [mail/](mail/README.md) (`MAIL_INVITATION_CREATED`, [inbox-reconcile](mail/cmd/inbox-reconcile/main.go), [inbox-redrive](mail/cmd/inbox-redrive/main.go), and `ServiceOnly` mTLS via [rpc/mailserver](../rpc/mailserver/server.go)); keep local [jobs/](../jobs/README.md) without NATS when one app owns both.

| Repair outcome / error | Action |
| --- | --- |
| `next_action = "dispose_and_reconcile_subscribers"` | Acceptance confirmed (stream or journal); approve `dispose` once, reconcile via [inbox-reconcile](mail/cmd/inbox-reconcile/main.go). |
| `next_action = "escalate_incomplete_history"` | Truncated/recreated history without confirmation; never authorizes retry. |
| `publication_history_unverified` | Inspection failed (incl. concurrent stream growth), no report; verify downstream independently, no retry. |
| `publication_repair_commit_unknown` / lost reply | Look up original `approval_id` in `app.publication_repair` on primary (match job, event, action) and check River state; follow committed decision once. Absent row while tx may run does not authorize another action — resolve and re-inspect. |
| `recovery_approval_invalid` | Fix approval file or operator. |
| `publication_repair_access_failed` | Fix DB grants. |
| `publication_ineligible` | Check approved action and retained job; investigate invalid stored args. |

## Stop new publications and preserve recovery on rollback

1. Stop or drain `invitations-api` replicas (or disable invitation creation) before pausing workers so no new `app.invitations` + `app.outbox_publication` rows commit.
2. Drain `invitations-relay` until zero `publish_event_v1` jobs are `running`, then keep it paused through maintenance or rollback.
3. Keep [00003_river.sql](migrations/00003_river.sql), [00004_publication_repair.sql](migrations/00004_publication_repair.sql), `app.outbox_publication`, `app.publication_repair`, and retained `app.river_job` rows intact; never run `Down` or delete bindings/evidence needed for `publication-repair` and subscriber reconciliation.

## Check delivery locally

With Docker and repo tools, run from the repository root:

```sh
just tools
export PATH="$PWD/.tools/bin:$PATH"
go test -count=1 -race -tags=integration -run '^TestInvitationDelivery$' ./examples/invitations/integration
go test -count=1 -race -tags=integration -run '^TestInvitationEventMailDelivery$' ./examples/invitations/integration
go test -count=1 -race -tags=integration -run '^Test(MailMatchReadCommittedAndConflictAdmission|EventMailReconcileAndRedrive|InvitationsPublicationRepair)$' ./examples/invitations/integration
```

| Test | Coverage |
| --- | --- |
| [delivery_test.go](../integration/delivery_test.go) | Native tx writer, relay stop post-PubAck, SQL River retry advance, withheld subscriber ACK, unknown `ce-type` v2, conflicting content |
| [event_mail_test.go](../integration/event_mail_test.go) | `Invitations` (`invitations` DB + `ServiceOnly` mTLS RPC) + `MAIL_INVITATION_CREATED` + `mail` DB/subscriber/worker/HTTPS fixture across broker outage, lost PubAck, pre-/post-commit subscriber faults, duplicate/conflicting events, owner RPC outage, pre-/post-uncertain revocation |
| [event_mail_recovery_test.go](../integration/event_mail_recovery_test.go) | `subscriber.Match` under `READ COMMITTED` races/index plans, lost final delivery (`inbox-reconcile` -> `inbox-redrive` -> `mail-worker`), concurrent delivery, purged gaps, stream recreation |
| [publication_repair_test.go](../integration/publication_repair_test.go) | Lost confirmation, already-accepted post-lost-PubAck, concurrent stream growth, purged/recreated history, auth refusals, DB errors |

[broker fixture](../../../tests/fixtures/broker/server.go) uses synthetic credentials and a single-node profile; qualify rescue time, rolling upgrades, and replicated delivery with the deployment owner before promotion.
