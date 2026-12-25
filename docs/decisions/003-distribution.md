# ADR 003 — Products own the source they use

## Decision

The platform library is modular Go source owned by each adopting product from its first commit. The default adoption path is a **full-platform copy with binary-level modularity**: a product copies the platform library once and wires only the packages each executable needs through ordinary Go imports so a single service or multiple services share one implementation.

| Adoption scope | When it fits | Product maintains |
| --- | --- | --- |
| Full platform library (default) | Standard path for every new product; ready to add jobs, RPC, messaging, auth, or adapters without re-copying. | Copied platform packages, dependencies, and portable tests; each executable links only what it imports. |
| Selected packages | Rare narrow utilities where minimizing repository footprint outweighs keeping the full shelf available. | Selected packages and tests; copy additional packages only when needed. |

Copy only the deployment templates, schemas, and tests needed for actual operations. Preserve third-party license notices and exclude synthetic test identities, fault harnesses, and template-only fixtures.

## Independence

* Products own their module path, service boundaries, deployment topology, and any product-specific shared packages.
* Each executable opens only the dependencies, credentials, and lifecycles it wires; keeping unused platform packages in the repository creates no obligation to run their infrastructure or apply their migrations.
* Products must build, test, and run without a template checkout, central SDK, or coordinated template releases.

## Fix propagation

* **Within one product:** Fix the shared platform package once, test affected callers, and release affected binaries.
* **Across independent products:** Port fixes and regression tests selectively, adapting to local business rules and applied schemas.
* **In the template:** Improve and expand shared platform bricks proactively for future products without coupling existing ones.

## Generation and compatibility

* Use standard contract generators strictly for derived wire bindings (OpenAPI for HTTP, Protobuf for RPC and events); keep application assembly, configuration, handlers, and business logic editable. Custom project generators, component installers, export metadata, and auto-updaters are excluded by design.
* **No template compatibility:** Change or delete template packages, layouts, commands, and docs directly without legacy aliases or parallel paths. Deployed products own compatibility for their own clients, stored data, and pending work ([ADR 007](007-release.md)).
