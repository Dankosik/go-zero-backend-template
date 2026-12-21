# P0.3 Keep River workers compatible across a database

[Delivery roadmap](../../roadmap.md#p0-repair-the-first-development-loop) · [Messaging guide](../../architecture/messaging/README.md) · [River leadership](../../architecture/messaging/jobs.md#three-failures-to-reproduce) · [ADR 005](../../decisions/005-delivery-profile.md)

**Goal.** Adding publication to a service with existing local jobs preserves those jobs through startup, leader turnover and broker outage. [Every eligible maintenance leader](../../../internal/platform/jobs/README.md) must understand all retained kinds, aliases and argument versions. Queue separation alone cannot protect schema-wide rescue.

## Exercise recovery

Use the [Messaging setup](../../../tests/messaging.md) and disposable stores. Run the [mixed worker test](../../../tests/adoption/worker_recovery_test.go) and [brokerless expiry test](../../../tests/adoption/testdata/messaging/services/orders/internal/expiryworker/recovery_test.go).

1. Commit future local work, introduce publication on the same database and leave the broker unavailable. Observe one committed local effect. The original publication stays recoverable.
2. Interrupt a claimant with attempts left. Check actual PostgreSQL leadership and the rescued job under both eligible leaders. Artificially aged claims test recovery logic, without establishing production recovery time.
3. Restore JetStream. Check the original ID and payload against the stream and job completion from a separate connection. Verify refusal of an unsupported retained kind and missing publication callbacks.

## Change a running owner

Grant the [worker login](../../../internal/platform/postgres/README.md#select-and-add-a-worker) only its required access. Keep the local executor independent of broker credentials. Add compatible readers before enabling writers and retain old decoders for parked and restorable work. Check outstanding work before [retiring a process](../../architecture/messaging/product.md#retire-a-process). The [deployment decision](../../../tests/messaging-release.md) requires separate evidence.
