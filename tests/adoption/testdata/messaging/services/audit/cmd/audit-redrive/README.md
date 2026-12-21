# Redrive one Audit case

Use the [recovery procedure](../../../../../../../../docs/architecture/messaging/recovery.md#controlled-redrive) after investigating the cause. The command operates on one Audit database and logical consumer. It sends nothing to JetStream. Run one canary first and verify the persisted effect before authorizing more work.

Apply the Audit migrations through the release runner. Restrict execution, the worker password and the approval file to a trusted operator job. The deployment must authenticate the operator, issue a unique approval and mount the reviewed configuration read-only. The fixture shares the Audit worker login. Anyone with direct access to that login can bypass command policy. The journal records operator assertions and cannot establish identity independently.

From the fixture root run the following command with a private file outside the checkout.

```sh
go run ./services/audit/cmd/audit-redrive -f /run/recovery/approved.yaml
```

Supply every field in one YAML or JSON document using the exact names shown, even when the value is zero or empty. Replace the bracketed values with the deployment's own inputs. Use canonical lowercase UUIDs. Keep personal data and secrets out of operator notes. Read one JSON report on stdout after success and capture diagnostics separately on stderr. TERM interrupts database work. A lost commit reply can leave an approved attempt recorded without a report.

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

| Action | Required changes from inspection | Durable result |
| --- | --- | --- |
| `inspect` | Fresh approval on every invocation | Audited metadata including state, event ID if known, last attempt ID, starts and limit. Original headers and payload stay in the database. |
| `redrive` | Fresh approval and positive total `Budget` | The approval ID becomes the attempt ID. The first start fixes the budget. A crash consumes one start. The normal handler validates the saved event and commits the matching effect and case closure together. |
| `reconcile` | Fresh approval and the interrupted `AttemptID` | Lock the case to exclude the prior writer and check the journal, receipt, effect and required follow-up. A verified outcome closes the case. Confirmed absence returns it to investigation without dispatch. A late conflicting receipt ends the attempt and requires investigation. |
| `discard` | Fresh approval and a written account of `Dependents` | Record the disposition separately from successful processing. Preserve the original and history. |

Inspect after any interruption or uncertain reply. Reconcile `redrive_requested` and `outcome_unknown` before another start. A confirmed rollback records a failure separately. Investigate again before issuing a fresh approval with the same budget. Stop on recurrence, disagreement between records, an unmet predecessor or an exhausted budget. Escalate malformed and conflicting evidence to the producer and record an explicit disposition. Never edit the original, reset the budget or send the retained copy to all subscribers.

The [implementation](../../../../../../../../internal/platform/inbox/redrive/redrive.go) takes the service's ordinary transactional apply function and a verifier. The verifier checks the same immutable identity and all required local effects, returns false only for an absent receipt and fails on inconsistent state. A service that enqueues a continuation must check its binding in the same transaction. The Projection test exercises that contract. Reconcile any external provider actions separately.

Run the following checks from the template root with Docker available.

```sh
go test -count=1 ./internal/platform/inbox/redrive
go test -race -count=1 -tags messaging ./tests/adoption/testdata/messaging/services/audit/cmd/audit-redrive
```
