# Send an invitation email from an event

[Invitations events](../README.md) · [Transactional mail](../../../../internal/platform/mail/README.md) · [Transactional Inbox](../../../../internal/platform/inbox/README.md) · [Invitations RPC](../../rpc/README.md)

Use this variant when a separate mail service sends the invitation email after receiving `invitations.created.v1` from JetStream. The event contains only `invitation_id`; neither recipient email addresses nor user tokens cross the broker or land in `app.inbox`, `app.inbox_quarantine`, or `app.mail_deliveries`.

## What each process owns

1. Provision the separate database `mail` with `roles=worker`. Run the [migration command](cmd/migrate/main.go) from this directory. It applies River, the Inbox and mail tables, [recovery records](migrations/00004_recovery.sql), the [pending delivery invariant](migrations/00008_pending_delivery.sql) and its [validation](migrations/00009_validate_pending_delivery.sql), [inbox reconciliation tables](migrations/00010_reconcile.sql), and the [verification queries](verify.sql). The migrator needs a direct connection. Give the worker login its own credentials.
2. **Subscriber ([`cmd/subscriber`](cmd/subscriber/main.go)):** wires `subscriber.CheckAccess` and `subscriber.NewApply` into the shared [subscriber runner](../../../../internal/platform/inbox/runner/runner.go). Startup checks Inbox, River enqueue and `app.mail_deliveries` permissions before opening JetStream and binding the pre-provisioned durable `MAIL_INVITATION_CREATED` (`invitations.created.v1`, `logical_consumer = mail.invitation_created`) with narrow `mail_sub` credentials. It makes **no network calls** to `Invitations` or the mail provider: in one PostgreSQL transaction it decodes via [contract.DecodeCreated](../contract/created.go), records `app.inbox`, and calls `mailenqueue.RecordTx` with `delivery_key = "invitation:" + invitation_id` and `send_by = ce-time + 24h`, then sends `DoubleAck` only after commit. A repeated `event_id` is suppressed by `app.inbox`; a different `event_id` for the same `delivery_key` is deduplicated after verifying matching `(source_kind, source_id, template_name, template_version)` or quarantined on mismatch; unknown `ce-type` versions (`incompatible`) and conflicting content under the same `event_id` (`conflict`) are captured in `app.inbox_quarantine` before `Term`.
3. **Reconciler ([`cmd/inbox-reconcile`](cmd/inbox-reconcile/main.go)):** scheduled one-shot command run by the infrastructure owner using `mail_worker` PostgreSQL access (checked directly on the inbox and reconciliation tables without linking River) and separate read-only JetStream recovery credentials (`_INBOX.mail_recovery`, never `mail_sub`). It registers or advances an explicit `(LogicalConsumer, Durable, Generation)` cursor in `app.inbox_subscription`, captures missed or advisory-reported deliveries into `app.inbox_quarantine` as `missing`, and records purged stream ranges in `app.inbox_reconcile_gaps`.
4. **Mail worker ([`cmd/worker`](cmd/worker/main.go)):** consumes River queue `mail` (`mail_send_v1`) with **no NATS credentials**. Before locking `app.mail_deliveries` in `Tx 1`, it calls `InvitationsMailService.GetInvitationMailData` over `ServiceOnly` mTLS ([`rpcclient.ConnectWorkerTLS`](../../../../internal/platform/peer/rpcclient/client.go), no user JWT or Keycloak dependency) to read the current `email` and revocation status outside any SQL transaction. If `Invitations` is unavailable, `app.mail_deliveries` stays `retryable` (`mail_source_unavailable`, `uncertain_since IS NULL`) while River retries up to `send_by`. If the invitation was revoked or deleted before an uncertain send, the worker cancels `app.mail_deliveries` (`revoked` / `not_found`) and completes the River job without contacting the provider.

## Run the owner and the consumer

Start the [mail source](../cmd/mail-source/main.go) in Invitations with its own [configuration](../cmd/mail-source/source.yaml). It uses the owner's application login. Match the server certificate DNS name to the worker's `Source.ServerName` and the client certificate DNS name to an entry in `RPC.AllowedPeers`. Supply the server and client key pairs separately. The worker must have no access to the owner's database.

Build the processes from the product root after [copying the source](../../../../docs/development/README.md#record-an-event-for-another-service).

```sh
bin=$(mktemp -d)
events=examples/invitations/events
go build -o "$bin/invitations-migrate" "./$events/cmd/migrate"
go build -o "$bin/mail-source" "./$events/cmd/mail-source"
go build -o "$bin/relay" "./$events/cmd/worker"
go build -o "$bin/publication-repair" "./$events/cmd/publication-repair"
go build -o "$bin/mail-migrate" "./$events/mail/cmd/migrate"
go build -o "$bin/subscriber" "./$events/mail/cmd/subscriber"
go build -o "$bin/inbox-reconcile" "./$events/mail/cmd/inbox-reconcile"
go build -o "$bin/inbox-redrive" "./$events/mail/cmd/inbox-redrive"
go build -o "$bin/mail-recover" "./$events/mail/cmd/mail-recover"
go build -o "$bin/mail-worker" "./$events/mail/cmd/worker"
```

Use `-f` with each process's own settings. Deploy compatible consumers before enabling the event-producing API. Check the owner health RPC with the worker identity. An unavailable source prevents sending and allows a later retry. The remote decision reflects the owner's state at lookup time. A subsequent revocation can race the external send. The local variant checks its source with row locks until the attempt commits. Neither variant can retract an accepted email.

## Avoid double enqueue

Choose one mail owner per product. When using the event-driven mail service, run `examples/invitations/events/cmd/api` and `examples/invitations/events/cmd/worker` against the `invitations` database (verified free of `app.mail_deliveries` by [`events/verify.sql`](../verify.sql)), and do not deploy the local [`examples/invitations/jobs`](../../jobs/README.md) producer or worker. Keep the local `jobs/` path self-contained without NATS when one application owns both invitations and email delivery.

## Failure and recovery boundary

| Failure point | What is committed | What the initiator sees | Who owns the next decision | How to verify the outcome |
| --- | --- | --- | --- | --- |
| Missing publication (relay stopped or River exhausted before JetStream acceptance) | `app.invitations`, `app.request_receipt`, `app.outbox_publication`, and `publish_event_v1` (`discarded` or `cancelled`) in `invitations` DB; nothing on `INVITATIONS` stream | `201 Created` (or safe retry via same `Idempotency-Key` if response was lost) | Invitations operator running [`publication-repair`](../cmd/publication-repair/main.go) | `inspect` shows `history_complete = true`, `accepted_seq = 0`, `confirmed_metadata = false`; approved `retry` writes `app.publication_repair` and re-arms the River job; relay completes it and downstream receives the event |
| Lost PubAck (JetStream accepted message, relay missed reply or exhausted retries) | Message exists on `INVITATIONS` stream (`accepted_seq > 0` or `confirmed_metadata = true`); `publish_event_v1` may stay `retryable`, `discarded`, or `cancelled` | `201 Created` | Invitations operator (`publication-repair` refuses `retry`, allows `dispose` only) + Mail reconciler | `inspect` returns `next_action = "dispose_and_reconcile_subscribers"`; approved `dispose` records `app.publication_repair`; Mail `inbox-reconcile` confirms sequence receipt |
| Exhausted delivery or lost final delivery (including lost JetStream advisory) | Message exists on `INVITATIONS` stream; no `app.inbox` receipt in `mail` DB | `201 Created` | Infrastructure owner running [`inbox-reconcile`](cmd/inbox-reconcile/main.go), then Mail operator running [`inbox-redrive`](cmd/inbox-redrive/main.go) | `inbox-reconcile` captures `missing` row in `app.inbox_quarantine`; approved `inbox-redrive` commits `app.inbox` + `app.mail_deliveries` + `mail_send_v1` once; `mail-worker` sends 1 email |
| Already applied effect (duplicate delivery, restart replay, or second `event_id` for same invitation) | `app.inbox` receipt and/or matching `app.mail_deliveries` row already committed | `201 Created` | Automatic suppression in subscriber; `subscriber.Match` checks `app.mail_deliveries` and `app.river_job` in one MVCC snapshot during redrive | Single `app.mail_deliveries` row, no second `mail_send_v1` job, `inbox-redrive` reports already applied or refuses conflicting spec before spending redrive budget |
| Uncertain email acceptance (timeout/drop after external provider request) | `app.mail_deliveries` has `uncertain_since IS NOT NULL` (`retryable` or `needs_reconciliation`) and request evidence; D3 `mail_pending_invariant` blocks reverting to `pending` | `201 Created` | Mail operator running [`mail-recover`](cmd/mail-recover/main.go) with provider evidence (`inbox-redrive` refuses to revive stopped/uncertain mail) | `app.mail_delivery_recovery` decision recorded; `mail-worker` obeys provider idempotency key or operator decision without duplicate external sends |
| Insufficient history (stream prefix truncated `first_seq > 1`, purged stream, recreated stream, or concurrent growth during inspection) | Producer has `app.outbox_publication` + `app.river_job`; Mail has `app.inbox_subscription` + open `app.inbox_reconcile_gaps` | `201 Created` | Producer: Invitations owner escalates (`retry` refused, never infers absence). Consumer: DB/service owner investigates open gap (`mail_worker` cannot close gaps) and fences recreated stream before registering a new generation | `publication-repair` returns `history_complete = false` (`next_action = "escalate_incomplete_history"`) or `ErrHistory`; `inbox-reconcile` records `app.inbox_reconcile_gaps` (`state = 'open'`) or fails closed with `ErrGeneration` until owner registers next generation (e.g. `g2`) |

## Scheduled reconciliation and recovery operations

- **Run `inbox-reconcile` on a schedule (infrastructure owner).** Configure [reconcile.yaml](cmd/inbox-reconcile/reconcile.yaml) with `mail_worker`, read-only JetStream recovery credentials (`_INBOX.mail_recovery`), `LogicalConsumer: mail.invitation_created`, `Durable: MAIL_INVITATION_CREATED`, and explicit `Generation` (for example `g1`). Bootstrap each generation once before steady-state scans:

  ```sh
  "$bin/inbox-reconcile" -f reconcile.yaml -init -start 1 -window 10s
  ```

  Run steady-state scans on an independent cron or scheduler without `-init`:

  ```sh
  "$bin/inbox-reconcile" -f reconcile.yaml -window 10s
  ```

  JSON coverage reports (`through_sequence`, `captured`, `pending`, `open_ranges`, `advisories_available`) go to `stdout` while diagnostics go to `stderr`. `mail_worker` cannot modify `start_sequence` or `source_created_ns` after registration and cannot update or delete rows in `app.inbox_reconcile_gaps`; only the database/service owner closes verified or disposed gaps with `resolved_by`, `resolved_at`, and `note`. If the stream is recreated, `inbox-reconcile` fails closed with `ErrGeneration` until recovery is fenced and registered under a new generation (`g2`).

- **Use [inbox-redrive](cmd/inbox-redrive/main.go) for a quarantined event.** Supply the mail worker login and an [Inbox decision](../../../../internal/platform/inbox/redrive/approval.go) under `Approval` including `Budget`, `AttemptID` and `Dependents`. Use the original logical consumer (`mail.invitation_created`). The command uses the subscriber's own decoder (`contract.DecodeCreated`) and `subscriber.Match`, which checks `app.mail_deliveries` and `app.river_job` in a single PostgreSQL snapshot so concurrent worker completion cannot trigger false `ErrUncertain` results, refuses conflicting specifications before spending redrive budget, resolves distinct events for the same invitation to one delivery, and never revives a stopped or uncertain mail attempt.

- **Use [mail-recover](cmd/mail-recover/main.go) for an existing delivery.** Follow the [approval procedure](../../../../internal/platform/mail/recover/README.md). Provide `Postgres`, `Operator`, `ApprovalFile` and, for retries or reissue, the worker's `Source` and `WorkloadTLS`. The process checks the owner outside the write transaction, then compares the locked delivery with the approved state. The worker resolves the recipient again on dispatch. Inspection and replay of a committed decision do not require a live owner. Use separate sending and verification credentials when needed.

## Safe rollback and pausing publications

- Follow the [publication pause procedure](../README.md#stop-new-publications-and-preserve-recovery-on-rollback) on `Invitations` first: drain `invitations-api` writes and `invitations-relay` before taking a maintenance window or rolling back binaries.
- Never drop applied migrations (`00001` through `00010`), `mail_pending_invariant`, `app.inbox`, `app.inbox_quarantine`, `app.inbox_subscription`, `app.inbox_reconcile_gaps`, `app.mail_deliveries`, or `app.mail_delivery_recovery` during rollback. Keep `inbox-reconcile`, `inbox-redrive`, `mail-recover`, and `publication-repair` operational so every previously committed invitation can still be reconciled and closed safely.

## Upgrade and pending delivery invariant

`app.mail_deliveries` requires every `pending` row to have `attempt_count = 0` and `uncertain_since IS NULL`, matching [the platform mail schema](../../../../internal/platform/mail/enqueue/schema.sql) and the local Jobs variants. Event Mail through `00007` omitted this check.

**Stop dispatch before the first scan or migration on a populated database.** Disable automatic restarts, autoscaling and scheduled launches. Stop every replica consuming the `mail` queue and wait for all in-flight attempts and processes to finish. Suspend the subscriber, redrive, recovery and other writers for the maintenance window. Keep them stopped through quarantine, validation and the final checks below. If you cannot establish or maintain this pause, stop the upgrade.

Verify that no `mail` job remains `running`. Investigate stranded attempts and their provider outcomes before proceeding. A snapshot of zero running jobs cannot prevent the next claim. A live worker could take an available job with prior attempts and no uncertainty timestamp, move it to `dispatching` and send again even after `00008`.

[00008](migrations/00008_pending_delivery.sql) adds `mail_pending_invariant` with `NOT VALID`, blocking new contradictions. [00009](migrations/00009_validate_pending_delivery.sql) validates existing rows in a separate Goose transaction. A contradiction raises PostgreSQL SQLSTATE `23514`. The [migration CLI](../../../../internal/platform/postgres/migrate/migrate.go) reports the generic `migration_failed`. If a release already failed, establish the same pause, inspect migration history and confirm the constraint state in `pg_constraint`. A committed `00008` with `convalidated = false` still protects new writes. Diagnose other failures separately.

### Find and quarantine contradictory deliveries

Run this scan under the pause. Record the results and provider evidence for each original `dedupe_scope` and `delivery_id` in a restricted incident record. Match jobs by delivery ID in their arguments because `river_job_id` may be stale or missing.

```sql
SELECT d.delivery_id, d.delivery_key, d.source_kind, d.source_id,
       d.status, d.attempt_count, d.first_attempted_at, d.last_attempted_at,
       d.uncertain_since, d.dedupe_scope,
       d.request_sha256 IS NOT NULL AS has_request_hash,
       d.provider_name, d.provider_message_id, d.last_error_code,
       d.send_by, d.river_job_id,
       j.id AS matched_job_id, j.state AS job_state, j.attempt AS job_attempt,
       j.max_attempts, j.finalized_at AS job_finalized_at,
       (SELECT count(*) FROM app.river_job r
        WHERE r.kind = 'mail_send_v1' AND r.queue = 'mail'
          AND r.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
          AND r.state = 'running') AS running_jobs,
       (SELECT count(*) FROM app.mail_delivery_recovery r
        WHERE r.delivery_id = d.delivery_id) AS recovery_decisions
FROM app.mail_deliveries d
LEFT JOIN LATERAL (
    SELECT id, state, attempt, max_attempts, finalized_at
    FROM app.river_job
    WHERE kind = 'mail_send_v1' AND queue = 'mail'
      AND args @> jsonb_build_object('delivery_id', d.delivery_id::text)
    ORDER BY (id = d.river_job_id) DESC NULLS LAST, id DESC LIMIT 1
) j ON true
WHERE d.status = 'pending'
  AND (d.attempt_count > 0 OR d.uncertain_since IS NOT NULL)
ORDER BY d.created_at, d.delivery_id;
```

For each result, bind its UUID as `$1` in each statement. Lock the delivery first, then all matching jobs in ID order. Compare the locked rows with the recorded evidence. Roll back on a mismatch, a running job, a lock timeout or any unexpected result. Investigate before repeating the scan. Keep provider lookups outside the transaction.

Preserve the original count, timestamps, request hash, provider identifiers, job attempts and recovery history. Never reset evidence or resend to make validation pass. Quarantine stops automatic sends while the owner reconciles the outcome. A fallback uncertainty timestamp marks the hold and cannot establish when a provider received the request.

```sql
BEGIN;
SET LOCAL lock_timeout = '1s';

SELECT delivery_id, status, attempt_count, first_attempted_at, last_attempted_at,
       uncertain_since, dedupe_scope, request_sha256 IS NOT NULL AS has_request_hash,
       provider_name, provider_message_id, last_error_code, river_job_id
FROM app.mail_deliveries
WHERE delivery_id = $1
FOR UPDATE;

SELECT id, state, attempt, max_attempts, finalized_at
FROM app.river_job
WHERE kind = 'mail_send_v1' AND queue = 'mail'
  AND args @> jsonb_build_object('delivery_id', $1::text)
ORDER BY id ASC
FOR UPDATE;
```

Only if the evidence still matches, run the following statements in the same transaction.

```sql
WITH quarantined AS (
    UPDATE app.mail_deliveries
    SET status = 'needs_reconciliation',
        uncertain_since = COALESCE(uncertain_since, last_attempted_at, first_attempted_at, clock_timestamp()),
        last_error_code = COALESCE(last_error_code, 'mail_reconciliation_required'),
        finalized_at = COALESCE(finalized_at, clock_timestamp())
    WHERE delivery_id = $1
      AND status = 'pending'
      AND (attempt_count > 0 OR uncertain_since IS NOT NULL)
      AND NOT EXISTS (
          SELECT 1 FROM app.river_job r
          WHERE r.kind = 'mail_send_v1' AND r.queue = 'mail'
            AND r.args @> jsonb_build_object('delivery_id', app.mail_deliveries.delivery_id::text)
            AND r.state = 'running'
      )
    RETURNING delivery_id
)
UPDATE app.river_job j
SET state = 'cancelled',
    finalized_at = clock_timestamp()
FROM quarantined q
WHERE j.kind = 'mail_send_v1' AND j.queue = 'mail'
  AND j.args @> jsonb_build_object('delivery_id', q.delivery_id::text)
  AND j.state IN ('available', 'scheduled', 'retryable', 'pending')
RETURNING j.id, j.state, j.attempt;

SELECT delivery_id, status, attempt_count, uncertain_since, last_error_code, finalized_at
FROM app.mail_deliveries
WHERE delivery_id = $1;
```

Issue `COMMIT` only if the delivery is now `needs_reconciliation` with its evidence intact and exactly the previously open jobs were cancelled. Zero cancellations can be correct when all jobs were terminal or absent. Otherwise issue `ROLLBACK`. Record the result. If the commit reply is lost, inspect the persisted delivery and jobs before deciding what remains to do.

### Validate before resuming

1. Repeat the scan. Require zero contradictory rows. Check each quarantined delivery against the incident record and verify that it has no open or running jobs.
2. Apply or resume the same approved release with unchanged SQL and manifest. Require successful `00009` and [verify.sql](verify.sql), then repeat the checks in step 1 before restoring any workers, writers or automatic restarts. On failure keep dispatch stopped and repair forward. Never drop the constraint or run `Down`.
3. Use [mail-recover](../../../../internal/platform/mail/recover/README.md) to inspect each hold and obtain approval for an eligible action. Check the [approval rules](../../../../internal/platform/mail/recover/approval.go) and prior decisions first. For example, `dispose` rejects a completed job. A `reissue` requires fresh eligibility, a future deadline and acknowledged duplicate risk. `confirm_accepted` requires provider evidence and a positive attempt count. If no action fits the facts, keep the hold and escalate to the service owner. Never invent attempts.

## Check locally

With Docker and the repository toolchain, run from the repository root:

```sh
just tools
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -count=1 -race -tags=integration -run '^(TestMailPendingInvariant|TestEventMailPendingUpgrade)$' ./tests/messaging/database
go test -count=1 -race -tags=integration -run '^Test(InvitationEventMailDelivery|InboxRedriveDoesNotResumeUncertainMail|MailMatchReadCommittedAndConflictAdmission|EventMailReconcileAndRedrive|InvitationsPublicationRepair)$' ./examples/invitations/integration
go test -count=1 -race -tags=integration -run '^TestInvitationEventMailAdoption$' ./tests/adoption
```
