# Audit subscriber

This adoption fixture consumes `orders.drafted.v1` from the `ORDERS` stream. It writes one append-only draft snapshot per logical subscriber and event ID in the [same transaction](internal/consumer/audit.go) as its [Inbox](../../../../../../internal/platform/inbox/README.md) receipt. It needs its own PostgreSQL database and JetStream durable. It has no River queue or Orders database access.

The database enforces the same draft limits as the consumer. Quantity fits a positive int32, the USD amount can be zero and the offer revision must be positive. The worker cannot edit an accepted snapshot.

## Rehearse locally

Use the repository Go toolchain and a local Docker daemon. Run from the repository root.

```sh
bash dev/tools.sh messaging
export PATH="$PWD/.tools/bin:$PATH"
go test -count=1 -tags=messaging ./tests/adoption/testdata/messaging/services/audit/internal/consumer
```

[The transaction test](internal/consumer/audit_test.go) holds the winning transaction open, observes a concurrent insert waiting on that transaction and checks the result from a separate connection. It also checks a second subscription, changed payload bytes and time spelling, unsupported types, malformed header values, reused stream sequences, a denied mutation and a final failed attempt.

[The delivery test](internal/consumer/delivery_test.go) denies quarantine insertion, delays the second attempt at COMMIT, drops the database reply and observes an outstanding broker delivery. The final delivery reuses the saved copy. A fresh event then commits before the subscriber disconnects. Check that the replacement confirms the duplicate without another effect. A panic after the next insert must leave the delivery pending, roll back the mutation and return a classified error.

## Run the subscriber

Provision the `audit` database with the worker and migrator logins. Apply [all migrations](migrations) with the migration command and check [the grants](verify.sql). Bind the worker to an existing explicit-ACK durable using [its own configuration](etc/audit.yaml). Keep `LogicalConsumer` stable across replicas and releases. An independent projection uses its own durable and logical identity. Choose a new `Generation` after stream replacement and register it with the recovery owner before consuming the new history.

```sh
cd tests/adoption/testdata/messaging
go run ./services/audit/cmd/audit -f services/audit/etc/audit.yaml
```

The example paths require mounted credentials. Before reporting `audit_ready` and pulling, the command checks the durable binding and the worker login's permissions to write the Audit entry, read and insert Inbox and quarantine records, and update the quarantine's last-seen timestamp and attempt count. Generated Inbox consumers use the same Inbox and quarantine permission check. SIGTERM stops pulls and joins the admitted transaction. The local four-second shutdown limit includes up to one second to observe NATS closure. A blocked PostgreSQL cancellation can keep pool cleanup waiting past this limit. Expect forced termination in that case. Restart with the same logical subscriber and generation, verify the receipt and effect, and reconcile outstanding deliveries before considering the drain complete.

Use durable records to verify outcomes. A log line can be lost when the process dies. `inbox_acknowledged` records a confirmed broker reply. `inbox_terminated` records a successful Term send. `inbox_uncertain` leaves the decision for redelivery or investigation. Do not copy raw payloads or credentials into operational logs.

Run [reconciliation](../../../../../../internal/platform/inbox/reconcile/README.md) independently of the subscriber. Follow [controlled redrive](cmd/audit-redrive/README.md) for a selected case. The fixture shares the worker login across these commands. Restrict command execution, approval inputs and database credentials to the owner's trust boundary.
