# ADR 003 — Products own the source they use

## Decision

The platform library is modular Go source owned by each adopting product from its first commit. Products copy either the full library or a selected subset and wire it through ordinary Go imports so a monolith or multiple services share one implementation.

| Adoption scope | When it fits | Product maintains |
| --- | --- | --- |
| Full platform library | Services will add capabilities over time. | All copied packages, dependencies, and portable tests. |
| Selected packages | Required capabilities are narrow or dependencies must stay minimal. | Selected packages and tests; copy additional packages only when needed. |

Copy only the contracts, configuration, migrations, and tests needed for actual operations. Preserve third-party license notices and exclude synthetic test identities, fault harnesses, and template-only fixtures.

## Independence

* Products own their module path, service boundaries, deployment topology, and any product-specific shared packages.
* Each executable opens only the dependencies, credentials, and lifecycles it uses; keeping a package in the repository creates no obligation to run its infrastructure or apply its migrations.
* Products must build, test, and run without a template checkout, central SDK, or coordinated template releases.

## Fix propagation

* **Within one product:** Fix the shared platform package once, test affected callers, and release affected binaries.
* **Across independent products:** Port fixes and regression tests selectively, adapting to local business rules and applied schemas.
* **In the template:** Improve shared packages for future adopters without coupling existing products.

## Generation and compatibility

* Use standard contract generators strictly for derived wire bindings; keep application assembly, configuration, handlers, and business logic editable. Custom project generators, component installers, export metadata, and auto-updaters are excluded by design.
* **No template compatibility:** Change or delete template packages, layouts, commands, and docs directly without legacy aliases or parallel paths. Deployed products own compatibility for their own clients, stored data, and pending work ([ADR 007](007-release.md)).
