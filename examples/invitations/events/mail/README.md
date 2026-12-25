# Send an invitation email from an event

[Invitations events](../README.md) · [Transactional mail](../../../../internal/platform/mail/README.md) · [Transactional Inbox](../../../../internal/platform/inbox/README.md) · [Invitations RPC](../../rpc/README.md)

Use this variant when a separate mail service sends invitation emails upon receiving `invitations.created.v1` from JetStream. Events carry only `invitation_id`; neither recipient emails nor user tokens cross the broker or land in `app.inbox`, `app.inbox_quarantine`, or `app.mail_deliveries`.

## Database and processes

Provision separate database `mail` (`roles=worker`) and run [cmd/migrate](cmd/migrate/main.go) from this directory over a direct connection (separate worker login). Applies River, Inbox/mail tables, [00004_recovery.sql](migrations/00004_recovery.sql), [00008_pending_delivery.sql](migrations/00008_pending_delivery.sql), [00009_validate_pending_delivery.sql](migrations/00009_validate_pending_delivery.sql), [00010_reconcile.sql](migrations/00010_reconcile.sql), and [verify.sql](verify.sql).

| Process | Credentials & role | Behavior |
| --- | --- | --- |
| [`mail-source`](../cmd/mail-source/main.go) ([`source.yaml`](../cmd/mail-source/source.yaml)) | `Invitations` app login; server/client mTLS key pairs | Serves `InvitationsMailService.GetInvitationMailData` (server DNS = worker `Source.ServerName`, client DNS in `RPC.AllowedPeers`; check health RPC with worker identity). Mail worker gets zero owner DB access. |
| [`subscriber`](cmd/subscriber/main.go) | `mail_worker` + narrow `mail_sub` (`MAIL_INVITATION_CREATED`, `mail.invitation_created`) | [inbox/runner](../../../../internal/platform/inbox/runner/runner.go) (`subscriber.CheckAccess`, `NewApply`). Zero network calls to `Invitations`/mail provider: one PG tx decodes [contract.DecodeCreated](../contract/created.go), writes `app.inbox`, calls `mailenqueue.RecordTx` (`delivery_key="invitation:"+id`, `send_by=ce-time+24h`), `DoubleAck` post-commit. Suppresses duplicate `event_id`; deduplicates distinct `event_id` for same `delivery_key` on matching `(source_kind, source_id, template_name, template_version)` (else quarantines); quarantines unknown `ce-type` (`incompatible`) and same-`event_id` mismatch (`conflict`) pre-`Term`. |
| [`inbox-reconcile`](cmd/inbox-reconcile/main.go) ([`reconcile.yaml`](cmd/inbox-reconcile/reconcile.yaml)) | `mail_worker` (direct inbox/reconcile grant check, no River) + read-only `_INBOX.mail_recovery` (never `mail_sub`) | Scheduled one-shot (infra owner). Tracks `(mail.invitation_created, MAIL_INVITATION_CREATED, Generation)` in `app.inbox_subscription`, captures missed/advisory deliveries in `app.inbox_quarantine` (`missing`), logs purged spans in `app.inbox_reconcile_gaps`. JSON coverage (`through_sequence`, `captured`, `pending`, `open_ranges`, `advisories_available`) on `stdout`, diagnostics on `stderr`. `mail_worker` cannot alter `start_sequence`/`source_created_ns` or update/delete gaps (DB/service owner closes via `resolved_by`/`resolved_at`/`note`); recreated stream fails closed (`ErrGeneration`) until new generation (`g2`). |
| [`worker`](cmd/worker/main.go) | `mail_worker`, **no NATS** | Consumes River `mail` (`mail_send_v1`). Calls `GetInvitationMailData` over `ServiceOnly` mTLS ([`rpcclient.ConnectWorkerTLS`](../../../../internal/platform/peer/rpcclient/client.go), no JWT/Keycloak) **outside SQL** before locking `app.mail_deliveries` in `Tx 1`. Unavailable owner keeps `retryable` (`mail_source_unavailable`, `uncertain_since IS NULL`) to `send_by`; pre-uncertain revoke/delete cancels (`revoked`/`not_found`) and completes River. Lookup reflects lookup-time state (later revocation can race send; local `jobs/` locks rows until attempt commit; neither retracts accepted mail). |
| [`inbox-redrive`](cmd/inbox-redrive/main.go) | `mail_worker` + [Inbox approval](../../../../internal/platform/inbox/redrive/approval.go) (`Budget`, `AttemptID`, `Dependents`, `mail.invitation_created`) | Uses `contract.DecodeCreated` + `subscriber.Match` (single PG snapshot of `app.mail_deliveries` + `app.river_job` avoiding false `ErrUncertain` on concurrent completion); refuses conflicting spec pre-budget, maps distinct events to one delivery, never revives stopped/uncertain mail. |
| [`mail-recover`](cmd/mail-recover/main.go) | `Postgres`, `Operator`, `ApprovalFile` (+ `Source`/`WorkloadTLS` for retry/reissue) | Follows [mail recovery](../../../../internal/platform/mail/recover/README.md). Checks owner outside write tx, compares locked row to approved state (worker re-resolves recipient on dispatch); inspect/committed-decision replay needs no live owner; separate sending/verification keys when needed. |

Bootstrap each reconcile generation once, then schedule steady-state scans:

```sh
"$bin/inbox-reconcile" -f reconcile.yaml -init -start 1 -window 10s # bootstrap (e.g. g1)
"$bin/inbox-reconcile" -f reconcile.yaml -window 10s                 # steady-state cron
```

Build all 10 binaries from the product root after [copying the source](../../../../docs/development/README.md#record-an-event-for-another-service), run each with `-f`, and deploy compatible consumers before enabling the event-producing API:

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

**Avoid double enqueue:** choose one mail owner per product. With event-driven mail, run `events/cmd/{api,worker}` against `invitations` (verified free of `app.mail_deliveries` by [events/verify.sql](../verify.sql)) without deploying local [examples/invitations/jobs](../../jobs/README.md).

## Mail-boundary failure handoffs

Producer `publication-repair` and pause/rollback rules live in [Invitations events](../README.md#stop-new-publications-and-preserve-recovery-on-rollback); the mail decision matrix lives in [mail recovery](../../../../internal/platform/mail/recover/README.md#decision-matrix). Callers see `201 Created` (or safe `Idempotency-Key` retry) across all post-commit faults:

| Failure point | Committed state | Owner & handoff |
| --- | --- | --- |
| Missing publication | `app.outbox_publication` + `publish_event_v1` (`discarded`/`cancelled`) in `invitations`; absent on `INVITATIONS` | Invitations operator runs [`publication-repair`](../cmd/publication-repair/main.go) (`inspect` → `retry`) → relay delivers. |
| Lost PubAck | On `INVITATIONS` (`accepted_seq>0` / `confirmed_metadata=true`); job `retryable`/`discarded`/`cancelled` | Invitations `dispose` only (`retry` refused) + Mail `inbox-reconcile` confirms receipt. |
| Lost final delivery / advisory | On `INVITATIONS`; no `app.inbox` row in `mail` | Infra [`inbox-reconcile`](cmd/inbox-reconcile/main.go) (`missing`) → Mail [`inbox-redrive`](cmd/inbox-redrive/main.go) commits `app.inbox` + `app.mail_deliveries` + `mail_send_v1` once → `worker` sends 1 email. |
| Duplicate / 2nd `event_id` | `app.inbox` and/or matching `app.mail_deliveries` row exists | Automatic dedup; `subscriber.Match` single-snapshot check skips duplicate job and rejects conflicting spec pre-budget. |
| Uncertain email send | `uncertain_since IS NOT NULL` (`retryable`/`needs_reconciliation`); `mail_pending_invariant` blocks revert to `pending` | Mail [`mail-recover`](cmd/mail-recover/main.go) with provider evidence (`inbox-redrive` refuses stopped/uncertain mail). |
| Insufficient history (`first_seq>1`, purge, recreation, growth) | Producer `app.outbox_publication` + `app.river_job`; Mail `app.inbox_subscription` + open `app.inbox_reconcile_gaps` | Producer escalates (`retry` refused); Mail DB/service owner resolves open gaps (`mail_worker` cannot) and fences recreated stream (`ErrGeneration` → `g2`). |

**Rollback:** run the [Invitations pause procedure](../README.md#stop-new-publications-and-preserve-recovery-on-rollback) first. Keep `00001..00010`, `mail_pending_invariant`, `app.inbox`, `app.inbox_quarantine`, `app.inbox_subscription`, `app.inbox_reconcile_gaps`, `app.mail_deliveries`, `app.mail_delivery_recovery`, and all four recovery CLIs intact.

## Upgrade and pending delivery invariant

`app.mail_deliveries` requires `pending` rows to have `attempt_count = 0` and `uncertain_since IS NULL`, matching [mailenqueue/schema.sql](../../../../internal/platform/mail/enqueue/schema.sql) and local Jobs (omitted in Event Mail `00001..00007`).

**Mandatory maintenance pause on populated DBs:** disable restarts, autoscaling, and schedules; stop all `mail` workers and drain in-flight attempts; suspend subscriber, redrive, recovery, and writers through quarantine, validation, and post-checks (abort if pause cannot be held). Confirm zero `running` `mail` jobs and investigate stranded attempts/provider outcomes—a zero-running snapshot cannot stop a live worker from claiming an available row with prior attempts and null `uncertain_since`, moving it to `dispatching`, and resending even after `00008`.

[00008](migrations/00008_pending_delivery.sql) adds `mail_pending_invariant` `NOT VALID`; [00009](migrations/00009_validate_pending_delivery.sql) validates existing rows in a separate Goose tx. Violation raises SQLSTATE `23514` (`migration_failed` in [migrate.go](../../../../internal/platform/postgres/migrate/migrate.go)). On failed release: hold pause, inspect migration history and `pg_constraint` (`00008` with `convalidated = false` still guards new writes), and diagnose other errors separately.

### Find and quarantine contradictory deliveries

Scan under the pause, saving results and provider evidence per original `dedupe_scope` and `delivery_id` in a restricted incident record (match jobs via `args` since `river_job_id` may be stale/missing):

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

For each hit, bind UUID as `$1`, lock delivery then matching jobs in ID order, and verify against recorded evidence (provider lookups outside tx; `ROLLBACK` on mismatch, running job, lock timeout, or anomaly). Preserve all counts, timestamps, hashes, provider IDs, job attempts, and recovery history—never reset or resend; fallback `uncertain_since` marks the hold only:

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

When evidence matches, execute in the same transaction:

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

`COMMIT` only if status is `needs_reconciliation`, evidence is intact, and exact open jobs were cancelled (zero valid if terminal/absent); else `ROLLBACK`. On lost commit reply, inspect persisted rows first.

### Validate before resuming

1. Re-run scan (0 contradictions); verify every quarantined row against incident record with 0 open/running jobs.
2. Apply/resume the same approved release (unchanged SQL/manifest), requiring `00009` + [verify.sql](verify.sql), then repeat step 1 before restoring workers/writers/restarts. On failure stay paused and repair forward—never drop constraint or run `Down`.
3. Resolve holds via [mail-recover](../../../../internal/platform/mail/recover/README.md) ([approval.go](../../../../internal/platform/mail/recover/approval.go)): `dispose` rejects completed jobs; `reissue` needs fresh eligibility, future deadline, acknowledged duplicate risk; `confirm_accepted` needs provider evidence + positive attempt count; if none fits, hold and escalate to service owner (never invent attempts).

## Check locally

With Docker and repo tools, run from the repository root:

```sh
just tools
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -count=1 -race -tags=integration -run '^(TestMailPendingInvariant|TestEventMailPendingUpgrade)$' ./tests/messaging/database
go test -count=1 -race -tags=integration -run '^Test(InvitationEventMailDelivery|InboxRedriveDoesNotResumeUncertainMail|MailMatchReadCommittedAndConflictAdmission|EventMailReconcileAndRedrive|InvitationsPublicationRepair)$' ./examples/invitations/integration
go test -count=1 -race -tags=integration -run '^TestInvitationEventMailAdoption$' ./tests/adoption
```
