# ADR 003 — Products own the source they use

## Decision

An agent takes the relevant Go packages, contract definitions, configuration examples, SQL and tests into an independent product repository. The product owns its copy from the first commit. Preserve applicable license notices. Keep credentials, test identities and project-specific risk exceptions out of the copy.

Use ordinary Go imports inside the product. A single binary and a group of independently released services can both use the same internal packages. The product team chooses its module boundaries, service boundaries and deployment model.

## Where a fix belongs

| Scope | How a correction reaches its callers |
| --- | --- |
| Several callers in one product | Fix the common package once. Test affected callers and release the affected binaries. |
| Two independent products | Port the relevant change and its regression test into each product that needs it. Adapt the change to that product’s interfaces and data. |
| The reference repository | Improve the implementation and its example for the next adopter. Existing products remain under their owners’ control. |

Independent copies can diverge. We accept the cost of porting fixes to avoid coupling products to a centrally versioned library, shared release schedule or template update protocol.

## What to generate

Use goctl, Buf and protoc for contract-derived code. Keep the application’s assembly, configuration and business logic editable. An agent can wire native clients and call shared helpers directly.

Custom project, service and worker generators, component installers, export synchronization metadata and automatic starter upgrades are outside the target architecture. The [simplification plan](../roadmap.md#simplify-the-existing-template) covers their removal. Replacing the assembly mechanism must preserve observable runtime guarantees such as worker recovery and correct readiness.

## Compatibility

The template makes **no backward compatibility promise**. Change or remove its APIs, layout and commands directly. Remove obsolete tests, CI paths and instructions with the superseded feature. Do not retain aliases, migration paths or parallel implementations solely for earlier template revisions.

Each product defines compatibility from its own consumers, persisted state and outstanding work. [Release responsibility](007-release.md) stays with the product. A template change grants no authority to alter a deployed product or its data.

## Acceptance

An independent product can build, test and run with its selected dependencies after access to this repository has been removed. The product can change its business model and port a selected fix without reconstructing the original starter revision.
