# Architecture decision records

[Overview](../../README.md) · [Roadmap](../roadmap.md)

An accepted direction records what the project intends to build. It says nothing about runtime readiness. A provisional choice has a named verification step before release. Preserve earlier records when a decision changes and link the replacement.

The [local runtime decisions](foundation.md) and [verification record](../../tests/foundation.md) document the implemented go-zero subset and its limits.

| Record | Status | Decision |
| --- | --- | --- |
| [001](001-go-zero.md) | Accepted direction | Use go-zero and goctl as the service foundation. |
| [002](002-delivery.md) | Provisionally selected | Use PostgreSQL, River, JetStream and a transactional Inbox for independent events. |
| [003](003-distribution.md) | Accepted direction | Start with one module and separate product generation from the reference shop. |

[Prior experiment notes](evidence.md) explain the trade-offs behind these choices. They are historical observations from another checkout and isolated fixtures.

Keep the decision, alternatives, consequences, evidence, owner and reversal condition together. A future record should supersede an earlier one explicitly when the assumptions change.
