# JetStream deployment

Pins: **NATS Server 2.15.4**, **NATS CLI 0.5.2**, **nats.go 1.56.0** ([tools](../../dev/README.md)). The [client](../../internal/platform/jetstream/README.md) dials one TLS endpoint; provision broker resources and per-role client certs before starting workers.

## Provision

1. **Streams:** Assign stream/durable owner, start boundary, subjects, recovery window, capacity, and generation ID. Create file-backed `Limits` + `DiscardNew` streams bounding messages, bytes, size, age, and explicit duplicate window; monitor expiry and recovery.
2. **mTLS & inboxes:** Set `verify_and_map: true` (trusted CA, identified server cert); map each client cert to a user subscribing only under `_INBOX.<role>.>` (pass prefix without wildcard). Keep CA signing keys and provisioning cert outside apps.
3. **ACLs:** Disable direct access; isolate trust boundaries on separate streams (table below).
4. **Provision via CLI:** Under the deployment identity, create event stream, max-delivery advisory stream, and durables from reviewed local JSON: `nats stream add --config=stream.json` and `nats consumer add STREAM --config=consumer.json` with `--no-context`, `--server`, `--tlsca`, `--tlscert`, `--tlskey`, `--inbox-prefix`. Verify limits, consumer config, and positive/negative role checks.
5. **Budgets:** `1` active handler/process, `1` pull at a time, `<=2` pending ACKs/durable; `max_batch=1`, `max_bytes=131072`, finite `max_expires`, explicit ACK, finite deliveries, no inactivity cleanup, deliver-all, headroom for subject/headers/reply metadata, and backoff > full processing budget.

| Role | Scope |
| --- | --- |
| Publisher | Approved event subjects |
| Pull worker | Consumer info, next, ACK for its named durable |
| Recovery | Ordinary stream info & lookup on selected streams (reads all stream subjects) |

## Stop, rotate, and recover

See [JetStream client](../../internal/platform/jetstream/README.md) (drain, uncertain deliveries) and [restore](../../docs/operations/restore.md). Preserve stored history and subscription state across rollouts, compare saved stream generation after replacement, and check retained records and receipts independently of advisories. Rotate certs with overlap and verify reconnect before dropping old trust.

Local profile runs one loopback server with synchronous storage—qualify multi-node storage, loss budgets, throughput, cert rotation, and recovery on target deployments.
