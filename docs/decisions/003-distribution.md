# ADR 003 — Products own the source they use

## Decision

[The platform](../../internal/platform/README.md) is a modular Go library. Each product owns the source it adopts from the first commit. Its agent can take the whole library or a subset. Both choices use ordinary Go imports and allow a monolith or independently released services to share one implementation.

| What the product takes | When it helps | What the product maintains |
| --- | --- | --- |
| All of `internal/platform` | The product will use several capabilities and wants them available locally as services evolve. | All retained packages, their dependencies and portable tests, including those outside the first binary. |
| Selected packages and their dependencies | The required operations are known or the product limits the dependencies it carries. | The selected source and tests. When adding a capability, bring over any missing dependencies too. |

Choose the contract definitions, configuration, migration inputs and application tests for the actual operation in either case. Preserve applicable license notices. Keep live credentials, synthetic identities and project-specific risk exceptions out of the application.

## What stays independent

The product chooses its module layout, service boundaries and deployment model. Put shared packages where their callers can import them under Go's `internal` rules. Each command selects its own dependencies, privileges and lifecycle. Copying a package creates no obligation to start its service, provision its infrastructure or apply its SQL.

The template supplies source. Products must build, test and run without access to this checkout, a centrally published template SDK or a coordinated template release. Products may organize and release their own shared libraries.

## Where a fix belongs

| Scope | How a correction reaches its callers |
| --- | --- |
| Several callers in one product | Fix the common package once. Test affected callers and release the affected binaries. |
| Two independent products | Port the relevant change and its regression test into each product that needs it. Adapt the change to that product’s interfaces and data. |
| The reference repository | Improve the implementation and its example for the next adopter. Existing products remain under their owners’ control. |

Independent copies can diverge. We accept the cost of [porting fixes](../development/README.md#port-a-fix) across products. Within the library, keep a shared technical decision in one place even if that adds a package to several copy recipes. Separate decisions that can change independently.

## What to generate

Use goctl, Buf and protoc for contract-derived code. Keep the application’s assembly, configuration and business logic editable. An agent can wire native clients and call shared helpers directly.

Custom project, service and worker generators, component installers, export synchronization metadata and automatic starter upgrades are outside the target architecture. The [simplification plan](../roadmap.md#simplify-the-existing-template) covers their removal. Replacing the assembly mechanism must preserve observable runtime guarantees such as worker recovery and correct readiness.

## Compatibility

The template makes **no backward compatibility promise**. Change or remove its APIs, layout and commands directly. Remove obsolete tests, CI paths and instructions with the superseded feature. Do not retain aliases, migration paths or parallel implementations solely for earlier template revisions.

Each product defines compatibility from its own consumers, persisted state and outstanding work. [Release responsibility](007-release.md) stays with the product. A template change grants no authority to alter a deployed product or its data.

## Acceptance

Verify the [chosen adoption path](../development/README.md#use-a-pattern-in-a-product) in a fresh product module. Exercise the operation without the original checkout. Check the dependencies of the product and each affected binary separately. A product can change its business rules and port a fix without reconstructing the original starter revision.
