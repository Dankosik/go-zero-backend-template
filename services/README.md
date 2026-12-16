# Reference shop

The [runnable foundation](../README.md#first-request) uses Standalone, Quotes and Rates. They demonstrate the same generator as a clean product. The shop services below remain design work.

[Architecture](../docs/architecture/README.md) · [Event contracts](../api/events/README.md) · [Failure tests](../tests/README.md)

The shop is the teaching and regression environment. A generated product starts without shop services, contracts, sample credentials or seed data. These are service designs. No executable is present yet.

| Service | Owns | Demonstrates |
| --- | --- | --- |
| [Catalog](catalog/README.md) | Published products and prices | RPC, PostgreSQL and cache-aside |
| [Orders](orders/README.md) | Order snapshots and status transitions | HTTP, RPC client, replay and Outbox |
| [Inventory](inventory/README.md) | Available stock and reservations | Inbox, concurrency and compensation |
| [Payments](payments/README.md) | Simulated charges and reconciliation | External idempotency, ambiguous outcomes and retry |
| [Notifications](notifications/README.md) | Delivery requests and attempts | Independent subscription and delayed work |
| [Gateway](gateway/README.md) | Public composition and request budgets | Authentication, fan-out and partial availability |

## Two independent milestones

**First reliable write.** Create a draft, enqueue `OrderDrafted` in the same transaction and deliver it to an audit projection in a separate consumer database. The audit projection is a small verification fixture. It does not reserve stock, charge a card or require the full shop. A committed draft must remain replayable when Catalog is offline.

**Full checkout.** A separate explicit placement action moves a draft into the checkout process. The following is the proposed choreography. The initial milestone can ship without it.

```text
Client → Gateway → Orders → Catalog → optional Valkey
                     │
                OrderCreated
                     ↓
                 Inventory ── StockRejected ──→ Orders
                     │
                StockReserved
                     ↓
                  Payments
                     ├── PaymentSucceeded → Orders → OrderConfirmed → Notifications
                     └── PaymentFailed → Orders → ReleaseRequested → Inventory
                                                                        │
                                                Orders ← StockReleased ─┘
```

Every arrow crossing a database boundary by event uses a producer Outbox and a consumer Inbox where local state changes. In this choreography, [Orders directs recovery after a definitive decline](../docs/patterns/research/saga-choreography.md#where-the-shop-directs-recovery). A future orchestrator would need explicit transition ownership, deadlines and recovery state.

## Failure rehearsal

| Event | Required observation |
| --- | --- |
| Price changes before a new order | Reject the stale quote without an order or event. A matching existing draft still replays its saved snapshot. |
| Two orders compete for one unit | Exactly one reservation wins. The other receives a business rejection. |
| Payment is definitively declined | Request release of the specific reservation and complete cancellation only after release is known. |
| Provider succeeds and its response is lost | Keep payment pending reconciliation. Do not retry with a new provider key or release stock on timeout alone. |
| Consumer stops after commit | Redelivery finds the committed ledger entry. No second stock mutation or follow-up event. |
| JetStream is offline | Committed publication obligations remain visible. Resume delivery with their original IDs. |
| Cache is offline | Fall back within an origin budget. Preserve authoritative decisions and replay. |
| Duplicate, delayed or contradictory events arrive | Recheck business state and correlation. Reconcile or quarantine an impossible transition. |

The baseline shop from the [previous template](https://github.com/Dankosik/go-backend-template/tree/062751a95e456bb9162ee07db9517a3b5539201c) also illustrates a small stateless calculation, a mixed HTTP and RPC client, and periodic polling. Preserve those use cases as profile tests when consolidating examples.
