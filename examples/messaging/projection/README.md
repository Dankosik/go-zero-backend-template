# Ordered draft projection

Disposable subscriber owning the projection DB independently of Audit (no shared receipts or DB access).

## Contract

Durable `PROJECTION_ORDERS` consumes `orders.*.v1` from `ORDERS` (`projection.orders`, `urn:example:orders`) carrying [OrderDrafted](../api/events/orders/events/v1/order_drafted.proto) bytes:

| Subject | Legal transition |
| --- | --- |
| `orders.drafted.v1` | Create entity at revision 1. |
| `orders.amended.v1` | Advance by 1 revision, same product, changed quantity. |

Each accepted transition enqueues a River job publishing `projection.applied.v1` to `PROJECTIONS` (new UUIDv7, source event ID in `ce-causationid`, same entity/revision/payload bytes). Relay verifies destination, subject, and binding; delivery may repeat without ordering guarantees.

## Commit and recover

Call `New` with a `projection_worker` pool (caller owns pool and JetStream). `Run` runs the subscription and repairs ready gaps for the provisioned stream generation until cancel or error. Run River relay separately with `Store.Authorize` and allowed destination publisher.

1. **`Apply` (caller tx):** reserves event ID and entity revision in `app.projection_changes`; replay must match immutable identity (timestamp spelling + payload digest); other facts conflict.
2. **Future revisions:** persist full delivery (coordinates, headers, body) in `app.pending_event` (exposes missing predecessor and first-received time) pre-ACK, with no Inbox receipt, projection write, or publication.
3. **Missing predecessors:** recover via normal consumer or authorized redrive with producer's original event—never synthesize from current snapshot; keep gap and escalate if history is untrusted.
4. **`Repair(ctx, logical)`:** scans a partial index on pending changes with `SKIP LOCKED` for the oldest ready successor (event ID tie-break; concurrent workers may finish out of order); returns `true` on application/conflict, `false, nil` when none ready.
5. **Closure & 7-day cleanup:** receipt, projection, mandatory `InsertTx`, and pending closure commit atomically; delayed contradictions quarantine original and block successors. `Match` requires matching receipt, transition, and retained job binding: River purges completed jobs after **7 days**, so a missing job with matching receipt/projection returns an **uncertain** outcome for investigation before closing.

Preserve projection, change journal, Inbox, quarantine, recovery decisions, and River history together; fence both workers pre-restore and keep prior readers while rollback may read retained records. No automatic gap expiry or owner history fetch.

## Repair behavior

- **`projection_repair_blocked`:** inspect `app.projection_changes` (`status='conflict'`) for the subscription; original stays locked, later revisions stay pending, other entities advance. Repair verifies subscription, `ORDERS`, nonempty generation, positive in-range sequence, and envelope match to journal event ID/entity/revision, then atomically quarantines (`invalid`/`incompatible`/`conflict`; check reader compatibility for `incompatible`) and marks conflict.
- **Journal-only fallback:** if stored copy is unreadable or lacks verifiable identity/coordinates, retain evidence in the journal alone (never reassign subscriber or borrow replay coordinates; reconcile with producer/owner).
- **Dual-copy preservation:** if redelivery already quarantined a different copy at the same coordinates, mark journal `conflict` and keep both copies intact (even if both decode).
- **`projection_repair_retry`:** `Run` scans on startup and immediately after progress; idle scans and retryable failures poll every `1s` unless cancelled. Retries with a fresh bounded scan after deadline, closed conn, transient PG error, or uncertain commit (closed rows skip; uncommitted stay eligible). Other errors (e.g., lost privileges) stop the subscriber.

## Rehearse locally

With Go, Docker, and pinned `nats`/`nats-server` on `PATH`, run from the repository root:

```sh
go test -count=1 -tags=integration ./examples/messaging/projection/integration
```

- `TestProjectionContinuation`: revoked/restored sequence privilege (enqueue rollback + retry), duplicate, contradictory, cross-subscription deliveries.
- `TestProjectionRepairAfterRestart`: crash after ACKed gap + unrelated draft; replacement applies predecessor, repairs gap, handles fresh-sequence repeat; checks River jobs and JetStream emissions.
- `TestProjectionRepairEvidence` / `TestProjectionRepairRetry`: damaged copies while another entity advances; row lock timeout, withheld commit reply until next scan, cancel, lost read privileges.
