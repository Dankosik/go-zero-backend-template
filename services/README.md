# Reference services and pattern examples

[Product vision](../docs/vision.md) · [Pattern catalog](../docs/patterns/README.md) · [Acceptance criteria](../docs/roadmap.md#p3-demonstrate-distributed-patterns)

Start with [Standalone](../README.md#first-request) for a local operation and [Quotes and Rates](../README.md#call-a-peer) for a typed peer call. These are runnable examples. The [draft delivery rehearsal](../tests/e2e/README.md) exercises a database write, durable publication and a separate consumer.

Keep the smallest scenario that demonstrates each guarantee. A focused integration test can be the entire example. Copy its technical mechanism into a product and leave the sample domain, synthetic users and fault injection in the test environment.

## Two independent milestones

**A reliable write.** Save a draft and its publication obligation together. Replay the accepted result with the peer offline. Stop the consumer after commit and inspect the effect after redelivery.

**A recoverable workflow.** A reservation, simulated payment and compensation suffice to demonstrate a Saga. A definite refusal can trigger release. Losing the payment reply requires inquiry before release. Interrupt the compensation and verify that another worker can resume it safely.

## Failure rehearsal

The following design notes explain individual problems. They do not require a separate service per row or a complete shop.

| Pattern | Minimal failure and observable result |
| --- | --- |
| [Display cache](catalog/README.md) | Interrupt the cache or delay a fill. A stale display cannot authorize a purchase. |
| [Replay](orders/README.md) | Lose a write reply. An authorized retry returns the saved result without another decision. |
| [Concurrency](inventory/README.md) | Two requests compete for one unit. One wins, and repeating a release cannot credit it twice. |
| [External effects](payments/README.md) | A provider accepts a simulated charge and drops the reply. Recover the result under the original identity. |
| [Independent delivery](notifications/README.md) | Stop the subscriber after commit. Redelivery cannot create a second send obligation. |

Use the [test plan](../tests/README.md) to choose the layer that can observe each outcome. Add more business behavior only when it exposes a failure these cases cannot demonstrate.
