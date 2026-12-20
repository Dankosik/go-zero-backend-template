# JetStream deployment

Use NATS Server 2.15.4, NATS CLI 0.5.2 and nats.go 1.56.0 for the local profile. Run `bash dev/tools.sh messaging` to install the test binaries in `.tools/bin`. The [client](../../internal/platform/jetstream/README.md) connects to a single TLS endpoint. Deploy broker resources and issue a separate client certificate per role before starting workers.

## Provision

1. Assign an owner to the stream and each durable. Choose a start boundary, approved subjects, recovery window, capacity and a generation identifier. Create a file-backed Limits stream with DiscardNew. Bound messages, bytes, message size and age. Set the duplicate window explicitly. Retaining accepted messages requires active monitoring of expiry and recovery progress.
2. Set `verify_and_map: true` on a server with a trusted CA and an identified server certificate. Map each client certificate to a scoped user. Give each user subscription rights only below its own `_INBOX.<role>.>` prefix. The client receives the prefix without the wildcard. Keep CA signing keys and the provisioning certificate outside all applications.
3. Give publishers the chosen event subjects. Give a pull worker only consumer info, next and ACK subjects for its named durable. Authorize ordinary stream info and message lookup for recovery on selected streams. A recovery identity can read all subjects within each selected stream. Use separate streams for separate trust boundaries. Keep direct access disabled.
4. Provision the stream, a separate stream retaining maximum-delivery advisories, and each durable using the deployment identity. Run `nats stream add --config=stream.json` and `nats consumer add STREAM --config=consumer.json` with reviewed local files. Supply `--no-context`, `--server`, `--tlsca`, `--tlscert`, `--tlskey` and `--inbox-prefix` explicitly. Verify the resulting limits, consumer configuration and both positive and negative role checks.
5. Budget one active handler per process, one pull at a time and at most two pending acknowledgements across the durable for the supplied client profile. Configure `max_batch=1`, `max_bytes=131072`, a finite `max_expires`, explicit ACK, finite deliveries, no inactivity cleanup and a first delivery policy of all retained messages. Use message sizes that leave space for subject, headers and reply metadata. Make every backoff interval cover the full processing budget.

## Stop and recover

Stop acquisition, join admitted work and await connection drain. Leave uncertain deliveries unacknowledged. Preserve stored history and subscription state when stopping a rollout. Compare the saved stream generation before resuming after replacement. Check retained records and local receipts independently of advisory delivery. Reissue credentials with an overlap period and exercise reconnect before removing old trust.

The local profile uses one loopback server and explicit synchronous storage. Qualify multi-node storage, loss budgets, throughput, certificate rotation and recovery on the target deployment before relying on them.
