# Catalog

[Shop flow](../README.md) · [Cache-aside](../../internal/platform/cache/README.md) · [RPC](../../api/proto/README.md)

Catalog owns published product identity, display data, prices and currencies. Expose a typed product lookup. A calling service supplies a product ID and receives a matching snapshot, a business absence or a dependency error. Inventory owns stock.

Keep a public display operation separate from the authoritative lookup. Admit it only under a declared staleness bound. Withdrawal requiring immediate effect rules out display reuse. Recheck access after waits. The [isolated example](../../tests/data.md#optional-display) exercises these limits before introducing Catalog.

Use PostgreSQL as the authority. Enable the [Valkey cache](../../internal/platform/cache/README.md) for reads with a [declared freshness bound](../../docs/patterns/research/cache-aside.md#deriving-a-freshness-bound). A purchase must check an [authoritative price or a valid quote revision](../../docs/patterns/research/optimistic-locking.md#when-another-service-owns-the-price). An unverified cached amount cannot authorize payment.

Prove valid and absent products, stale cache invalidation, bounded fallback on cache outage and reply identity. Keep published RPC methods compatible with previous clients.
