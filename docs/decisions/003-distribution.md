# ADR 003 — Products own the source they use

## Decision

Products own their copy of nilshift from the first commit. By default, keep **one shared platform copy at the product repository root**. Services share the source through ordinary Go imports. Each executable links only the packages it needs.

| Adoption scope | When it fits | Product maintains |
| --- | --- | --- |
| Full platform library in product monorepo (default) | Standard path for every new product; multiple services share one platform copy and each binary links only what it imports. | One shared platform copy at the product root; unused packages may stay on the shelf for future services or be deleted cleanly with their module dependencies. |
| Selected packages | Standalone single-purpose repository where minimizing module dependencies and CI scope outweighs keeping unused bricks available. | Selected packages and tests; copy additional packages only when needed. |

Copy only the deployment templates, schemas, and tests needed for actual operations. Preserve third-party license notices and exclude synthetic test identities, fault harnesses, and fixtures used only to verify nilshift.

## Independence

* Products own their module path, service boundaries, deployment topology, and any product-specific shared packages.
* Each executable opens only the dependencies, credentials, and lifecycles it wires; keeping unused platform packages in the repository creates no obligation to run their infrastructure or apply their migrations.
* Products must build, test, and run independently of the nilshift checkout, a central SDK, or coordinated upstream releases.

## Fix propagation

* **Within one product:** Fix the shared platform package once, test affected callers, and release affected binaries.
* **Across independent products:** Port fixes and regression tests selectively, adapting to local business rules and applied schemas.
* **In nilshift**, develop reusable components for future products while keeping existing copies independent.

## Generation and compatibility

* Use standard contract generators strictly for derived wire bindings (OpenAPI for HTTP, Protobuf for RPC and events); keep application assembly, configuration, handlers, and business logic editable. Custom project generators, component installers, export metadata, and auto-updaters are excluded by design.
* **Compatibility belongs to the product.** Change or remove nilshift packages, layouts, commands, and docs directly without legacy aliases or parallel paths. Deployed products own compatibility for their own clients, stored data, and pending work ([ADR 007](007-release.md)).
