# Worked examples

Start with the [action and test index](../README.md#create-a-product) and [copy guide](../docs/development/README.md). Each example owns its business decisions and contracts; the [platform](../internal/platform/README.md) supplies reusable mechanisms.

Package lists show how to copy a subset. Products owning the [whole library](../docs/decisions/003-distribution.md) import directly; adding another service reuses that copy and adds only the new contracts, settings, SQL, and app code.

| Example | Decision to study |
| --- | --- |
| [Standalone](standalone/) | Mount one JSON operation and change its rule ([run locally](../README.md#first-request)). |
| [Invitations](invitations/README.md) | Protect a durable write, replay the result, and optionally enqueue a job or publish an event. |
| [Booking](booking/) | Map verified callers to a product-specific reservation policy. |
| [Inventory](inventory/) | Reserve fungible stock, reject late release after confirmation, and recover release after a lost reply. |
| [Browser confirmation](browser-confirm/) | Protect an append-only browser action with an OIDC session. |
| [Notes](notes/) | Protect edits with a revision and tolerate an optional display-cache outage. |
| [RPC](rpc/README.md) | Choose required vs optional peers, partial previews, and method grants. |
| [Messaging](messaging/) | Handle delayed work, publication, duplicates, and recovery across Orders, Audit, and Projection. |
| [Payments](payments/README.md) | Reconcile a lost charge reply across API, River worker, and recovery CLI without double debit or premature release. |

## Shared rules for all examples

* Keep `integration/` and [tests/fixtures/](../tests/fixtures/) outside production products.
* Pass `-f` to local binaries (defaults target template paths); run adoption and test commands with `GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local` (plus local Docker socket for `-tags=integration`; see [integration prerequisites](../tests/README.md)).
* Local synthetic fixtures prove no production SLA or live provider semantics.

Run package tests from the repository root, e.g. `go test -count=1 ./examples/invitations/...`.
