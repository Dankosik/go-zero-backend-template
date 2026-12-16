# Gateway

[Shop flow](../README.md) · [Identity](../../internal/platform/identity/README.md)

The optional gateway composes public responses, authenticates the caller and allocates an end-to-end deadline. Forward verified identity through a trusted channel. Each service still authorizes the operation it owns.

Use bounded parallel reads for independent sources. Cancel obsolete calls. Distinguish required data from optional enrichment in the public contract. Preserve idempotency keys on writes and avoid automatic retries of ambiguous operations. Keep order, payment and stock state in their services.

Prove cancellation, one slow dependency, an optional dependency outage, invalid credentials and propagation of a safe retry instruction. The first shop flow can reach Orders directly.
