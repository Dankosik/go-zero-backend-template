# Audit subscriber

Consumes `orders.drafted.v1` from `ORDERS`, writing one append-only snapshot per logical subscriber and event ID to `app.audit_entry` in the [same transaction](internal/consumer/audit.go) as its [Inbox](../../../internal/platform/inbox/README.md) receipt. Uses its own PostgreSQL DB and JetStream durable (no River queue or Orders DB access). DB constraints match consumer validation (positive `int32` quantity, USD amount `>= 0`, positive offer revision); workers cannot edit accepted snapshots.

## Run the subscriber

Provision `audit` (worker + migrator logins), apply [migrations](migrations), and verify [grants](verify.sql). Bind an existing explicit-ACK durable via [etc/audit.yaml](etc/audit.yaml) (mounted credentials required). Keep `LogicalConsumer` stable across replicas/releases (independent projections use own durable/logical ID); register a new `Generation` with the recovery owner after stream replacement.

```sh
cd examples/messaging
go run ./audit/cmd/audit -f audit/etc/audit.yaml
```

Wires [consumer.CheckAccess](internal/consumer/audit.go) and `consumer.Apply` into [inbox/runner](../../../internal/platform/inbox/README.md#subscriber-lifecycle-inboxrunner), checking `app.audit_entry` grants before logging `audit_ready`. Shutdown limit is `4s` (incl. up to `1s` NATS closure; blocked PG cancellation forces exit—restart with same logical subscriber/generation, verify receipt/effect, reconcile pending deliveries). Verify outcomes via durable records, not logs (`inbox_acknowledged`, `inbox_terminated`, `inbox_uncertain`); never log payloads or credentials. Run [reconciliation](../../../internal/platform/inbox/reconcile/README.md) independently.

## Controlled redrive

Follow [controlled redrive](../../../docs/architecture/messaging/recovery.md#controlled-redrive) after root-cause investigation. This one-shot CLI targets one Audit DB and logical consumer, sends nothing to JetStream, and starts with one canary whose persisted effect is verified before further runs.

**Trust boundary:** apply Audit migrations first; restrict CLI execution, `audit_worker` password, and read-only approval file to a trusted authenticated operator job with unique approvals. Because this fixture shares `audit_worker` across subscriber, reconcile, and redrive, direct login access bypasses policy and the journal records assertions rather than independent identity proof.

Run from the repository root with a private file outside the checkout:

```sh
go run ./examples/messaging/audit/cmd/audit-redrive -f /run/recovery/approved.yaml
```

Supply one YAML/JSON document with **all** exact field names (even when `0` or `""`), canonical lowercase UUIDs, and no PII/secrets in notes. Prints one JSON report on `stdout` (diagnostics on `stderr`); `SIGTERM` interrupts DB work (lost commit reply may record an attempt without output).

```yaml
Postgres:
  Address: "<loopback address and port>"
  Database: audit
  User: audit_worker
  PasswordFile: /run/secrets/audit-worker
  CAFile: /run/secrets/postgres-ca.crt
  MaxConns: 1
Approval:
  ID: "<unique authorization UUID>"
  Actor: "<authenticated operator>"
  Consumer: audit.order_drafted
  CaseID: "<quarantine UUID>"
  Action: inspect
  Reason: "<incident and reason>"
  Budget: 0
  AttemptID: ""
  Dependents: ""
```

Every call needs a fresh `Approval.ID`: `inspect` (metadata only; originals stay in DB), `redrive` (positive total `Budget`; `ID` becomes attempt ID; first start fixes budget; crash consumes a start), `reconcile` (interrupted `AttemptID`; reconcile `redrive_requested`/`outcome_unknown` before another start), `discard` (written `Dependents`; preserves original/history). Follow [recovery.md](../../../docs/architecture/messaging/recovery.md#controlled-redrive) transitions: inspect after interruption/uncertain reply; re-investigate rollbacks before reusing budget; stop on recurrence, record mismatch, unmet predecessor, or exhausted budget; escalate malformed/conflicting evidence; never edit originals, reset budget, or broadcast copies. [redrive.go](../../../internal/platform/inbox/redrive/redrive.go) takes transactional `Apply` + verifier (checks immutable identity, local effects, and same-tx continuation binding as in Projection; `false` only on absent receipt, error on inconsistency; reconcile external providers separately).

## Verify locally

With Docker and repo tools, run from the repository root:

```sh
just tools
export PATH="$PWD/.tools/bin:$PATH"
go test -count=1 ./internal/platform/inbox/redrive
go test -count=1 -tags=integration ./examples/messaging/audit/integration/consumer
go test -race -count=1 -tags=integration ./examples/messaging/audit/integration/redrive
```

- [audit_test.go](integration/consumer/audit_test.go): concurrent insert lock + separate-conn check, 2nd subscription, payload/time drift, unsupported types, malformed headers, reused sequences, denied mutation, final failed attempt.
- [delivery_test.go](integration/consumer/delivery_test.go): denied quarantine insert, delayed `COMMIT`, dropped reply + final delivery reusing saved copy, post-commit disconnect + replacement dedup, post-insert panic rollback/classified error.
