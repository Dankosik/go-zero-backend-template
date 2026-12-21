# S07 — Run Outbox and Inbox without an exported product

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** Demonstrate one committed change, one publication obligation and one local consumer effect using the reusable packages directly. Keep only the domain logic needed to observe those boundaries.

**Requires.** [S02](02-contract-generation.md) supplies event and RPC bindings, [S03](03-command-inventory.md) supplies image and command selection, and [S06](06-river-workers.md) supplies the worker registration used by the integrated run. The existing [process rehearsal](../../../tests/e2e/README.md) can be traced and simplified before those results land.

## Work

- Start with the [Messaging guide](../../architecture/messaging/README.md). Follow `tests/adoption/messaging.go`, `tests/e2e/messaging_lab_test.go` and `tests/integration/messaging_images_test.go`. They combine exported scaffolds, rewritten imports, template-rendered Buf inputs and separately compiled commands.
- Use explicit source and standard bindings for the required producer, relay and consumer. Reuse `tests/adoption/testdata/messaging/` where it already supplies code and SQL. Check the compatibility and resilience callers of those paths before moving files. Keep synthetic principals, process barriers and broker credentials isolated in tests.
- Preserve the database and privilege boundaries. The producer saves the decision, replay result and publication obligation together. The relay checks the original authorized destination and payload. The subscriber commits its receipt and local effect before acknowledging. Exercise a required follow-up in the same transaction when selected.
- Separate generation-only assertions from actual runtime checks in `tests/adoption/messaging_products_test.go` and `messaging_boundaries_test.go`. Update `dev/policy/messaging-tests.txt` with any moved cases. Keep an image check that observes the effect under the intended role.

**Decision.** Retain separate processes where a real crash, redelivery or credential boundary requires them. Use a smaller integration test for everything else. [S11](11-recovery-scope.md) decides the scope of specialized recovery.

**Starting check.** With the [Messaging prerequisites](../../../tests/messaging.md#reproduce-a-failure), compare `TestMessagingDraftDelivery`, `TestMessagingReadiness`, `TestMessagingShutdown` and `TestMessagingPressure` in `./tests/e2e` with `TestMessagingSmokeImages` in `./tests/integration`. Use the messaging build tag. Keep process and image observations distinct.

## Acceptance

- Force enqueue failure and verify rollback. Commit with the broker offline while capacity remains. A matching retry returns the saved result without a second write or unnecessary Catalog lookup.
- Interrupt the relay after broker acceptance and before job completion. Verify the original ID, bytes and destination on retry. Revoked publication permission prevents a send.
- Stop the subscriber before commit and after commit before ACK. Observe actual redelivery and inspect one receipt, one local mutation and any required follow-up through an independent connection. A conflicting payload cannot become another successful application.
- Exercise shutdown, recovery and image startup without `new-project`, template substitution or a starter module on the runtime path. Check the retained [Messaging cases](../../../tests/messaging.md) and their selected jobs.

**Handoff.** Give [S09](09-repository-checks.md) the surviving integration cases and [S10](10-remove-generator.md) the retired template consumers. Report unresolved recovery limits to [S11](11-recovery-scope.md). The [release decision](../../../tests/messaging-release.md) stays separate.
