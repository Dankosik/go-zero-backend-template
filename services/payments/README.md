# Payments

[Shop flow](../README.md) · [Durable jobs](../../internal/platform/jobs/README.md)

This example uses a simulated provider and synthetic data. Payments owns payment intent, stable provider keys, attempts, provider references and reconciliation. It never accepts real payment credentials.

After a reservation, record one payment intent and enqueue work atomically with the Inbox entry. Contact the provider outside the database transaction. A confirmed terminal result produces one follow-up event. A lost response leaves an uncertain intent that must be reconciled using the same provider identity. See [when the payment provider has already acted](../../docs/patterns/research/request-idempotency.md#when-the-payment-provider-has-already-acted).

Test an explicit decline, success followed by disconnect, retry after a worker crash and contradictory callbacks. Demonstrate that no timeout alone creates a second charge or [releases reserved stock](../../docs/patterns/research/saga-choreography.md#what-makes-a-release-safe).
