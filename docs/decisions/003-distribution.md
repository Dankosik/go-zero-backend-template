# ADR 003 — Products own the source they use

## Decision

[The platform](../../internal/platform/README.md) is a modular Go library owned by the adopting product from its first commit. Adopt the whole library or a subset via ordinary Go imports so a monolith or separate services share one implementation.

| Scope | When it fits | Product maintains |
| --- | --- | --- |
| All of `internal/platform` | Services will add capabilities over time. | All retained packages, dependencies, and portable tests, including unused ones. |
| Selected packages and dependencies | Operations are known or dependencies are tight. | Selected source and tests; copy missing dependencies when expanding. |

Copy only contracts, config, migrations, and tests needed for actual operations. Keep license notices; exclude live credentials, synthetic identities, and project-specific risk exceptions.

## Independence

* Products own module layout, service boundaries, deployment model, Go `internal` placement, and any own shared libraries.
* Each command picks its dependencies, privileges, and lifecycle; copying a package creates no obligation to run its service, provision infrastructure, or apply SQL.
* Products must build, test, and run without this checkout, a central SDK, or coordinated template releases.

## Fix propagation

| Scope | How fixes reach callers |
| --- | --- |
| Multiple callers, one product | Fix once, test affected callers, release affected binaries. |
| Independent products | [Port the fix](../development/README.md#port-a-fix) and regression test selectively, adapting to local interfaces and data. |
| Reference repository | Improve the template and example for future adopters without affecting existing products. |

We accept selective porting across diverging copies. Keep each shared technical decision in one package even if multiple recipes copy it; separate independently changing decisions.

## Generation and assembly

* Use goctl, Buf, and protoc strictly for contract-derived code; keep assembly, config, and logic editable so callers wire native clients and shared helpers directly.
* Custom project, service, and worker generators, component installers, export sync metadata, and auto-updaters are removed and outside the target architecture ([simplification](../roadmap.md#simplify-the-existing-template)). Assembly changes must preserve runtime guarantees (worker recovery, readiness).

## Compatibility and acceptance

* **No template compatibility:** Change or delete template APIs, layout, commands, obsolete tests, CI, and docs directly—no aliases, shims, or parallel paths for older revisions. Products own compatibility for their consumers, data, and pending work ([ADR 007](007-release.md)).
* **Acceptance:** Verify the [adoption path](../development/README.md#use-a-pattern-in-a-product) in a fresh module without this checkout, check product and per-binary dependencies separately, and confirm rule edits and fix ports work without reconstructing the starter revision.
