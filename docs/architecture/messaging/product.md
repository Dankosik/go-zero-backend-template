# Product integration and file ownership

[Stage 4 guide](README.md) · [Capability catalog](../../../internal/platform/README.md) · [Source adoption](../../development/README.md#use-a-pattern-in-a-product) · [Local checks](../../../tests/messaging.md)

## Choose only the required processes

Start with the business obligation. Pick the implementation and failure test that demonstrate it. Use ordinary Go packages inside the product. Keep separate processes where a crash, deployment or credential boundary requires them.

| Need | What the application owns | What it uses |
| --- | --- | --- |
| Disposable poll | Timer, operation and shutdown | Process only |
| Safe HTTP retry | Request equality, authorization and saved result | [Idempotency](../../../internal/platform/idempotency/) and PostgreSQL |
| Durable local task | Stable job kind, deadline and conditional effect | [Jobs](../../../internal/platform/jobs/README.md), River and PostgreSQL |
| Required event | Producer transaction, binding and authorized relay | [Outbox](../../../internal/platform/outbox/README.md), River and PostgreSQL. Only the relay needs JetStream |
| Independent subscription | Logical identity, effect and recovery policy | [Inbox](../../../internal/platform/inbox/README.md), subscriber PostgreSQL and JetStream |
| Mandatory follow-up | Enqueue in the transaction that records the effect | Inbox plus local jobs or Outbox |

## Developer walkthrough

For a task that must run after a restart, start with [draft expiry](../../../tests/adoption/testdata/messaging/services/orders/internal/expiryworker/README.md). Persist the deadline and enqueue on the same transaction. Stop the worker, let the deadline pass and verify one effect after restart with the broker absent. The worker must check the current revision and deadline before applying the effect.

For a separate subscriber, follow the [process rehearsal](../../../tests/e2e/README.md).

1. [Orders](../../../tests/adoption/testdata/messaging/services/orders/README.md) defines request equality, authorization, event identity, payload and saved result. Save the decision and enqueue together. Force an enqueue failure and check that neither survives. With the broker stopped and capacity available, accept the request and retry with the same key.
2. Run the publication worker independently. Check the original destination and binding before publishing. Interrupt the relay after broker acceptance. On retry compare identity and bytes, then check completion in the producer's database.
3. [Audit](../../../tests/adoption/testdata/messaging/services/audit/README.md) commits its receipt and local effect together before acknowledging. Restart after commit and before acknowledgement. Verify redelivery against one stored effect. A conflicting duplicate requires investigation.
4. Keep recovery available if normal consumption stops. Check the [reconciliation result](../../../internal/platform/inbox/reconcile/README.md#read-the-result) and verify the subscriber's own records.

Take just the transaction, configuration, SQL and tests that the product needs. Define product contracts and review generated bindings. Leave test identities, process barriers, broker credentials and shop data in the fixture.

## Check the command boundary

Separate producer wiring from relay startup. Importing a relay package in the producer can bring NATS into that binary even if the worker is disabled in configuration. Check the actual per-command packages with `go list -deps`, mounted settings, credentials and observed effect. Inspect repository command IDs with `just list-targets --json`.

| Target | Boundary |
| --- | --- |
| Standalone API | Runs without database, queue or broker settings |
| Producer API | Transactional enqueue only. Exclude NATS, relay and worker startup wiring |
| Local jobs worker | Executes its own queues without broker access. Understands retained kinds for schema-wide maintenance |
| Plain subscriber and reconciliation | Worker login and broker access. River only when a required follow-up uses it |
| Serving commands | Keep the migrator, DDL and migration credentials in a separate release job |

Give each long-running worker a bounded shutdown and a probe that observes its effect. A reconciliation command can finish after a verified pass. A tick alone cannot establish that durable work completed. Verify the [worker grants](postgres.md) and [leadership rules](../../../internal/platform/jobs/README.md#leader-policy-and-rollout) before enabling writers.

## Add a component to an edited product

The product owns its copy. Port a [focused change and its regression test](../../development/README.md#port-a-fix). Review the affected imports, commands, settings, dependencies and SQL. Keep the product's business rules and ownership boundaries.

For example, to add local jobs to an existing application database, [add the missing worker login](../../../internal/platform/postgres/README.md#select-and-add-a-worker), keep the application login, and append the required migrations. Install the matching River schema before SQL that uses its objects. Verify role grants, an existing row and the committed migration history. Run the [database checks](../../../tests/messaging/database/) on disposable data.

Register each executable queue and every retained kind needed for maintenance in ordinary worker code. Deploy compatible readers to every eligible leader before admitting a new kind. During rollback, keep readers able to resolve previously accepted work. See the [mixed worker recovery test](../../../tests/adoption/worker_recovery_test.go).

## Retire a process

Retiring source or a command never authorizes deleting product data. The deployment owner should check the live system under a write fence before retiring its last worker or reader.

1. Stop every writer of the affected work, including retries and follow-ups. Record the owner, deployed version and candidate. Keep the workers, decoders, recovery tools and credentials available while draining.
2. Inspect the [River backlog by queue, kind and state](../../../internal/platform/jobs/README.md#detect-and-repair-stalled-work) on the owner database. Account for scheduled, running, retrying, cancelled and discarded work. Check [uncertain publication outcomes](../../../internal/platform/outbox/README.md#investigate-a-final-claim) against the original decisions and subscriber evidence.
3. Check pending and unacknowledged deliveries on each affected durable. [Reconcile](../../../internal/platform/inbox/reconcile/README.md#read-the-result) through the last accepted sequence. Inspect pending positions and open ranges across generations. Zero broker counters can hide a lost final attempt.
4. In each subscriber database, inspect unresolved [quarantine and recovery decisions](recovery.md#controlled-redrive). Verify effects and required follow-ups or record an authorized disposition with its dependents. Keep processing available if any obligation or uncertain outcome remains.

```sql
SELECT logical_consumer, resolution_state, count(*)
FROM app.inbox_quarantine
WHERE resolution_state NOT IN ('resolved_redriven', 'resolved_discarded')
GROUP BY logical_consumer, resolution_state;

SELECT count(*) AS unfinished_attempts
FROM app.inbox_recovery WHERE finished_at IS NULL;
```

These queries use the Audit schema. Check the [retention and restore windows](operations.md#retention-is-an-end-to-end-constraint) before removing the last compatible reader. Preserve applied SQL, decision records and recovery history. Remove a command, probe, grant or credential only after its last user is gone. Verify the remaining commands and their permissions.
