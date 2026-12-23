# Send an invitation email from an event

[Invitations events](../README.md) · [Transactional mail](../../../../internal/platform/mail/README.md) · [Transactional Inbox](../../../../internal/platform/inbox/README.md) · [Invitations RPC](../../rpc/README.md)

Use this variant when a separate mail service sends the invitation email after receiving `invitations.created.v1` from JetStream. The event contains only `invitation_id`; neither recipient email addresses nor user tokens cross the broker or land in `app.inbox`, `app.inbox_quarantine`, or `app.mail_deliveries`.

## What each process owns

1. Provision the separate database `mail` with `roles=worker`. Run the [migration command](cmd/migrate/main.go) from this directory. It applies River, the Inbox and mail tables, [recovery records](migrations/00004_recovery.sql), the [pending delivery invariant](migrations/00008_pending_delivery.sql) and its [validation](migrations/00009_validate_pending_delivery.sql), and the [verification queries](verify.sql). The migrator needs a direct connection. Give the worker login its own credentials.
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
go test -count=1 -race -tags=integration -run '^Test(InvitationEventMailDelivery|InboxRedriveDoesNotResumeUncertainMail)$' ./examples/invitations/integration
go test -count=1 -race -tags=integration -run '^TestInvitationEventMailAdoption$' ./tests/adoption
```
