# ADR 003 — One runtime module and two outputs

**Status — accepted direction.** Template maintainers own the generator and updates. Product teams own their adopted checkout, release schedule and deployment.

## Decision

Start with a single runtime Go module and independent service commands. Keep infrastructure code under `internal/platform`. Use the source repository to demonstrate the complete shop. Generate a clean product with its own module path and selected capabilities. Preserve the MIT notice and record the source revision.

Allow one nested [tool module](../../dev/tools/go.mod). It contains declarations and checksums for goctl, the two Protobuf plugins and govulncheck. Keeping their build graph separate lets the product update its runtime dependencies independently. Root `./...` checks skip this module, so verify both graphs and scan all four `tool` targets explicitly. Export both manifests with their installer and verification policy. Keep executable plugins on PATH for goctl and Buf and scan the installed generators.

The demonstration must use the same generator and integration paths offered to adopters. A generated product must build and pass CI without shop data, a checkout of the source template or a running generator. Its own pinned tools run during verification of generated outputs. [ADR 009](009-repository.md) separates template adoption checks from product checks and preserves the distribution inventory for future upgrades.

Isolated verification uses a private home and stops mise configuration discovery at the staging directory. A temporary directory inside another project can otherwise inherit tools missing from the product lock.

Risk acceptance belongs to the product team. A shared tool manifest can have the same digest in both repositories, so copying an exception could accept a finding without product approval. Initialize new products with an empty, product-owned [exception policy](../../dev/templates/product-security.md#risk-acceptance) and record its delivered hash in `.foundation-files.json`. Changes to the exporter affect future exports only.

Export uses Go and Git. Scope local generation to the tools each operation uses. Workers need Go, including the worker generated for a shared image check. APIs add the checked goctl build, peer selection adds Buf and RPC generation requires the full set. Event schemas add Buf and protoc-gen-go. Both `just generate` and `just check` use the generator's combined requirements before rendering. Full CI explicitly runs `just verify-tools` before the shared source checks so every export still verifies the complete generator set. If a generator starts using an unchecked tool, temporarily restore full validation before generation. Keep diagnostics separate from installation and restrict `doctor` to core, image and release.

## Distribution trade-offs

One committed file list drives distribution and command inventory. Each command's YAML and active transitive imports must agree. Keep the clean export independent of the adoption fixture. The [four-product check](../../tests/data.md#product-matrix) exercises preservation, rejection and recovery.

For [Messaging adoption](../../dev/component.md), use a verified local starter checkout and an independently approved full successor SHA. Reconstruct the prior release from product provenance and check the original distribution inventory. The installer stages a reviewed three-way patch with the corresponding return patch. A product does not carry the full exporter. Reconsider a signed payload if adopters cannot retain starter commits. A file digest alone cannot recover the input for a merge.

| Model | Benefit | Cost |
| --- | --- | --- |
| Copy every file forever | Complete product control | Repeated fixes across diverging copies |
| Publish every integration as a module now | Central dependency updates | Early public API commitments and release overhead |
| Staged hybrid | Start locally, extract proven packages and upgrade repository files by patch | Two explicit update paths to maintain |

Adopt the staged hybrid. Extract a versioned library only after independent products share a stable contract, failure model, compatibility needs and maintenance owner. Candidate packages include Outbox, Inbox, idempotency, messaging, cache and test support. No second library repository is needed at inception.

Use [reviewable starter upgrades](../development/README.md) for CI, Docker, generator assets and conventions. A template release cannot silently update a copied project. Preserve the earlier product revision, test upgrades on edited services and publish migration notes when a change cannot be automated.

Reconsider the module boundary if teams require separate source access, incompatible dependencies or a public SDK. Independent deployment alone does not require separate Go modules.
