# ADR 009 — Ordinary Go repository and boundary enforcement

## Decision

Organize the repository as one ordinary Go module with strict automated architectural boundaries rather than custom meta-tooling:

* **Portable platform packages:** Shared platform packages must compile and pass standalone unit tests without Docker or test-harness imports so adopting products can copy them cleanly ([ADR 003](003-distribution.md)).
* **Isolated examples:** Reference services demonstrate real callers, contracts, SQL migrations, and business policies without cross-importing one another.
* **Automated boundary checks:** Enforce direct layer import isolation through linter rules, and enforce cross-example isolation, transitive dependency isolation, registered test build tags, banned module rules, and clean cross-platform compilation through pure-Go repository checks without a secondary scripting runtime.
* **Process side-effect isolation:** Keep dependencies with process-wide side effects (such as signal-owning server runtimes, broker clients, or migration DDL runners) separated by package so producers, one-shot migrators, and stateless APIs link only what they actually use.
* **Strict test and generation verification:** Keep Go binding generation, config validation and test verification in Go. Separate fast default tests from opt-in integration and live-provider suites. Reject silent test skips, empty package runs and incomplete test executions in CI.
* **Optional web tooling:** Generate TypeScript declarations directly from service-owned OpenAPI specifications. A separate CI job verifies typed Fetch calls against mounted Go services. Keep Node dependencies out of the Go build, standard generation checks and runtime images.

## Consequences

* Repository-wide checks catch cross-package regressions reliably without brittle custom test-selection heuristics, while Markdown-only changes can take a fast documentation-lint path.
* Green local and CI runs prove only the exercised synthetic boundaries; production artifacts, providers, and deployment rollouts remain the adopting product's responsibility ([ADR 007](007-release.md)).
