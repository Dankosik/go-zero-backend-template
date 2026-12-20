# P0.3 Keep River workers compatible across a database

[Delivery roadmap](../../roadmap.md#p0-repair-the-first-development-loop) · [Messaging guide](../../architecture/messaging/README.md) · [River leadership](../../architecture/messaging/jobs.md#three-failures-to-reproduce) · [ADR 005](../../decisions/005-delivery-profile.md)

**Goal.** Adding publication to a service with existing local jobs preserves those jobs through startup, leader turnover and broker outage. Unsupported combinations fail before files change. This result is required for P2 workers that share a River schema.

**Prerequisites.** Independent of the other P0 tasks. Use a committed template, the [Messaging setup](../../../tests/messaging.md) and disposable stores. A defines the supported combinations for B. C verifies the generated processes from B. Prepare the recovery fixture while implementing B.

## A. Reproduce the mismatch and choose the supported layout

From the starter, set `DEST` to an unused absolute path outside the checkout. Use the generated product’s pinned tools.

```sh
go run ./dev/generator new-project example.org/tester "$DEST" --jobs --outbox
cd "$DEST"
just add-service reminders worker --jobs
```

Provision one owner database using the [worker setup](../../../internal/platform/postgres/README.md#select-and-add-a-worker). Commit a future `reminders_task_v1` job via River in the owner transaction. Confirm the row from a new connection before adding the relay.

```sh
just add-worker reminders relay --preview --outbox
just add-worker reminders relay --outbox
```

On the baseline, inspect the two registrations in [the durable template](../../../dev/templates/durable.go.tmpl). Compare the relay registry with a complete registry against the same database. Supply valid worker callbacks so that an unfinished handler cannot mask the mismatch.

**Baseline.** With only the publication kind, [jobs.Run](../../../internal/platform/jobs/client.go) returns `job_kind_unregistered`. A registry containing the local task and publication can pass that check. This isolated comparison proves neither election nor execution. The generated relay also opens JetStream before starting River.

**Decision to settle.** Choose the smallest supported arrangement that keeps every eligible maintenance leader compatible with every retained kind, alias and argument version in that schema. Align retention, rescue and retry settings. A single combined worker is an option when its dependencies can start together. For independent local progress, show how maintenance and scheduling remain available from cold start without NATS. A partial fetcher may only run if it cannot become leader and a qualified leader remains available.

**Accept.** Specify the supported path from local jobs to mixed work, what must be rejected, and the upgrade order for already deployed workers. Check the reverse addition as well. Queue separation and `FetchOnlyKnownKinds` alone cannot protect schema-wide rescue. An empty table at startup gives no guarantee about later writes.

## B. Enforce the layout from generation through startup

- Follow [service and worker creation](../../../dev/generator/workers.go), [profiles and worker cases](../../../dev/internal/profile/profile.go) and [component preview](../../../dev/component.py). Apply the same compatibility decision to every route that can introduce a worker. Distinguish inserters, subscribers and reconciliation commands from workers eligible for leadership.
- Keep registration and startup validation together. Preserve checks for unknown retained kinds and incomplete relay authorization. Avoid adding broker credentials to a local-only command or merging independent owners’ databases.
- Update the [product instructions](../../../dev/templates/product.md#add-a-durable-command) with one supported procedure for an edited service. Upgrade eligible readers before new writers and retain old decoders for parked or restorable work. Stop incompatible writers before rollback.

**Accept.** Extend [worker tests](../../../dev/generator/workers_test.go), [export tests](../../../tests/adoption/messaging_products_test.go) and the [edited-product case](../../../tests/adoption/component_test.go) where affected. Preview and apply agree. A rejected request identifies the conflict and leaves commands, profiles, SQL, grants and edited files unchanged. A supported addition preserves applied migrations, builds, appears in command inventory and is repeatable. Preserve jobs-only, relay-only and unrelated service operation.

## C. Prove progress after replacement

Use real PostgreSQL and the supported product layout. Supply a working fixture task, publication policy and effect probe. Extend the [brokerless expiry rehearsal](../../../tests/adoption/testdata/messaging/services/orders/internal/expiryworker/recovery_test.go) and [mixed-release checks](../../../tests/compatibility/messaging/release_test.go) where they observe the same guarantees.

1. Start with NATS unavailable and retain both kinds. Observe a due local job complete and its business effect commit once. The publication remains recoverable with its original identity.
2. With two eligible replicas, identify the active leader, interrupt a claimant with attempts left and replace the leader. Observe actual succession and recovery of overdue or stuck work. Inspect the database for unexpected discard, cancellation or cleanup.
3. Restore JetStream. Check the stored publication against the original ID and payload and verify completion from a separate connection. Repeat with an unsupported retained kind. An incompatible leader must never take responsibility for it.

**Exit.** Show the generated product’s state before and after each intervention. Keep refusal of an incomplete leader registry as a negative control. Local results leave the [deployment gates](../../../tests/messaging-release.md#six-adr-005-gates) open.
