# S07 — Run Outbox and Inbox without an exported product

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** Demonstrate one committed change, one publication obligation and one local consumer effect using the reusable packages directly. Keep only the domain logic needed to observe those boundaries.

## Current checks

Use [the explicit processes](../../../tests/adoption/testdata/messaging/services), [end-to-end interventions](../../../tests/e2e/README.md) and [image checks](../../../tests/integration/messaging_images_test.go). Inspect the [required results](../../../dev/policy/messaging-tests.txt). Test principals and process barriers stay inside the fixture.

[Original task and baseline](https://github.com/Dankosik/go-zero-backend-template/blob/3beb9adac128105c42d15b5507f4b24c1a3def1a/docs/roadmap/simplification/07-event-delivery.md)

## Acceptance

- Force enqueue failure and verify rollback. Commit with the broker offline while capacity remains. A matching retry returns the saved result without a second write or unnecessary Catalog lookup.
- Interrupt the relay after broker acceptance and before job completion. Verify the original ID, bytes and destination on retry. Revoked publication permission prevents a send.
- Stop the subscriber before commit and after commit before ACK. Observe actual redelivery and inspect one receipt, one local mutation and any required follow-up through an independent connection. A conflicting payload cannot become another successful application.
- Exercise shutdown, recovery and image startup without project generation, template substitution or a starter module on the runtime path. Check the retained [Messaging cases](../../../tests/messaging.md) and their selected jobs.
