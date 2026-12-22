# Worked examples

Start with the [action and test index](../README.md#create-a-product) and [copy guide](../docs/development/README.md). Each example owns its business decisions and contracts. The [platform](../internal/platform/README.md) supplies the reusable mechanisms. Keep example-specific integration tests and [fixtures](../tests/fixtures/) in the test environment.

The package lists in the examples show how to take a subset. A product that already owns the [whole library](../docs/decisions/003-distribution.md) can import those packages directly. When adding a second service, reuse the product's copy and bring over the new service's contracts, settings, SQL and application code.

| Start here | Decision to study |
| --- | --- |
| [Standalone](standalone/) | How to mount a single JSON operation and change its rule. [Run it locally](../README.md#first-request). |
| [Invitations](invitations/README.md) | How to protect a durable write, recover the original result and optionally enqueue a job or publish an event. |
| [Booking](booking/) | How another product maps a verified caller to its own reservation policy. |
| [Inventory](inventory/) | How to reserve limited fungible stock, reject late release after confirmation and recover idempotent release after a lost reply. |
| [Browser confirmation](browser-confirm/) | How an OIDC session protects a browser action. Each successful confirmation creates a new record. |
| [Notes](notes/) | How a revision protects an edit and how a display read tolerates an optional cache outage. |
| [RPC](rpc/README.md) | When to require a peer, when a partial preview is safe and where to authorize a method. |
| [Messaging](messaging/) | How Orders, Audit and Projection handle delayed work, publication, duplicates and recovery. |
| [Payments](payments/README.md) | How a payment API, River worker and recovery command reconcile a lost charge reply after restart without a second debit or premature reservation release. |

Run an ordinary package test such as `go test -count=1 ./examples/invitations/...` from the repository root. See [integration prerequisites](../tests/README.md) for checks with external dependencies.
