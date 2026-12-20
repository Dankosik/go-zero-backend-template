# ADR 003 — One module and two outputs

**Status — accepted direction.** Template maintainers own the generator and updates. Product teams own their adopted checkout, release schedule and deployment.

## Decision

Start with a single Go module and independent service commands. Keep infrastructure code under `internal/platform`. Use the source repository to demonstrate the complete shop. Generate a clean product with its own module path and selected capabilities. Preserve the MIT notice and record the source revision.

The demonstration must use the same generator and integration paths offered to adopters. A generated product must build and pass CI without shop data, a checkout of the source template or a running generator. Its own pinned tools run during verification of generated outputs. [ADR 009](009-repository.md) separates template adoption checks from product checks and preserves the distribution inventory for future upgrades.

## Distribution trade-offs

In the installed data profile, select integrations only when exporting a new product. One committed file list drives distribution and command inventory. Each command's YAML and active transitive imports must agree. Keep the clean export independent of the adoption fixture. The [four-product check](../../tests/data.md#product-matrix) exercises preservation, rejection and recovery. Revisit this rule when an adopter needs a supported upgrade of an edited product.

| Model | Benefit | Cost |
| --- | --- | --- |
| Copy every file forever | Complete product control | Repeated fixes across diverging copies |
| Publish every integration as a module now | Central dependency updates | Early public API commitments and release overhead |
| Staged hybrid | Start locally, extract proven packages and upgrade repository files by patch | Two explicit update paths to maintain |

Adopt the staged hybrid. Extract a versioned library only after independent products share a stable contract, failure model, compatibility needs and maintenance owner. Candidate packages include Outbox, Inbox, idempotency, messaging, cache and test support. No second library repository is needed at inception.

Use [reviewable starter upgrades](../development/README.md) for CI, Docker, generator assets and conventions. A template release cannot silently update a copied project. Preserve the earlier product revision, test upgrades on edited services and publish migration notes when a change cannot be automated.

Reconsider the module boundary if teams require separate source access, incompatible dependencies or a public SDK. Independent deployment alone does not require separate Go modules.
