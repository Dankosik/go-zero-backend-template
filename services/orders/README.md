# Orders

[Shop flow](../README.md) · [Idempotency](../../internal/platform/idempotency/README.md) · [Outbox](../../internal/platform/outbox/README.md)

The [disposable Orders fixture](../../tests/adoption/testdata/messaging/services/orders/README.md) implements draft creation, replay, expiry and publication. Its buyer and Catalog are test inputs. The shop's placement flow remains a separate milestone.

Orders owns a buyer's saved snapshot, request identity and order state. Authorize every attempt. On a matching retry return the existing draft before calling Catalog. On a miss verify the product, expected amount in minor units and currency before opening the write transaction. See [when the price binds](../../docs/patterns/research/optimistic-locking.md#when-another-service-owns-the-price).

The winning insert creates one draft and enqueues one draft event. A competing insert loads the saved result and compares the input. Save no second event. On an uncertain commit guide the caller to reuse the key. A post-commit metrics callback cannot replace the enqueue. See [one draft through two replicas](../../docs/patterns/research/request-idempotency.md#one-draft-through-two-replicas).

Placing an order is a separate transition. It can start stock reservation and payment. Track rejection, pending reconciliation, confirmation and compensation explicitly. Verify conflicts, missing versus zero price, stale quotes, offline replay, simultaneous attempts and lost commit responses.
