# Reconcile a stopped subscription

[Inbox](../README.md) · [Recovery](../../../../docs/architecture/messaging/recovery.md) · [Capture budget](../../../../docs/architecture/messaging/operations.md) · [Diagnostics SQL](../../../../docs/operations/sql/inbox_diagnostics.sql)

**Promise.** One-shot recovery command; schedule independently of the subscriber (even with pulls stopped). Read the last **completed** pass in the subscriber's PostgreSQL DB (completed passes can leave open work).

## CLI and registration

Apply [Audit migrations](../../../../examples/messaging/audit/migrations), provision [ORDERS durable](../../../../deploy/nats/testdata) + recovery identity reading `ORDERS`/`JS_ADVISORIES`, and adapt [audit-reconcile.yaml](../../../../examples/messaging/audit/etc/audit-reconcile.yaml) (recovery mTLS cert/key/reply prefix, Audit worker pool, matching logical consumer/durable/generation):

```sh
go build -o /tmp/audit-reconcile ./examples/messaging/audit/cmd/audit-reconcile
/tmp/audit-reconcile -f "$RECOVERY_CONFIG" -init -start 1
/tmp/audit-reconcile -f "$RECOVERY_CONFIG"
```

* **Flags:** `-f` config; `-init -start <seq>` registers inclusive start (`1` for Audit deliver-all); omit `-init` on later scans (name changes hit wrong receipts/quarantine); `-window <dur>` sets `Register`/`Scan` grace (`0` investigates immediately; Audit uses `10s` for three `3s` ACK waits, `30s` pass cap — measure before adopting).
* **`Register` checks:** No leading/trailing whitespace on logical consumer, durable, or generation; grace nonnegative and `<` stream `MaxAge`. Identical re-registration is idempotent; changing start, route, durable, or filter for `(logical_consumer, generation)` fails — preserve and investigate.

## Read the result

Successful runs print one JSON report (nonzero exit → inspect durable state, rerun with original identity; earlier copies may have committed despite lost replies). Never delivers, ACKs, or replays effects.

* `completed_at`, `duration_ms`, `generation`, `through_sequence`: verify against schedule/stream; alert on stale completion.
* `earliest_deadline`: estimated `MaxAge` expiry of oldest pending original (purge/shortened retention can drop sooner); alert on shrinking margin.
* `advisories_available`, `unverified_advisories`: advisory read status and unusable references (inspect source history); alert on missing/unreadable advisories.
* `pending`, `captured`: in-grace eligible messages vs newly quarantined this pass (missing outcomes may commit late; hold until [redrive or disposition](../../../../docs/architecture/messaging/recovery.md#controlled-redrive)); alert on rising quarantine.
* `open_ranges`, `oldest_open_at`: open unverified ranges across all generations (filtered streams include unrelated subjects, so interval length ≠ missing effects).

Query progress and open gaps via [inbox_diagnostics.sql](../../../../docs/operations/sql/inbox_diagnostics.sql).

**Closing gaps:** Workers open ranges; only DB owner closes them using producer records, replay decisions, and originals. Update `state` to `verified` (with evidence) or `disposed` (authorized residual uncertainty) plus `resolved_by`, `resolved_at`, and nonempty `note`. Restrict `UPDATE` to exact `(logical_consumer, stream_generation, from_sequence, to_sequence)` and `state = 'open'`, require `1` affected row, retain interval.

## Coverage and failure boundaries

* **Scope:** Small-history scan for one exact subject on a bounded Limits stream (Audit has no parked revisions). Reads max-delivery advisories by exact sequence; if unavailable, walks retained filter through `LastSeq` (ignores `AckFloor`/pending counters).
* **Checkpoints:** Reads receipts/quarantine outside TX; before capturing, rechecks generation, then rechecks both stores inside capture TX (late commits avoid duplicates). Broker calls run outside DB TX (budget extra reads for high-capture passes).
* **Coverage TX:** Final read checks `FirstSeq`, deleted positions, and stream creation (`MaxAge` sets `earliest_deadline`; if `MaxAge` < window, fails without advancing). Preserves vanished pending positions, excludes proven decisions, opens unverified ranges, and rejects stale concurrent completions (retry interrupted scans under same registration).
* **Recreation / restore:** Recreation, sequence regression, or divergent restore invalidates coverage. Fence stale writers, reconcile histories, register a new operator-assigned generation (even when undetected automatically); pre-recreation restored originals scan under the new generation and prior advisories become unverified ([independent restore](../../../../docs/architecture/messaging/recovery.md#restore-independently-backed-up-stores)).

Verify with [reconcile_test.go](../../../../tests/resilience/reconcile_test.go) (Docker + pinned NATS tools): `go test -count=1 -race -tags integration -run '^TestReconcile' ./tests/resilience`.
