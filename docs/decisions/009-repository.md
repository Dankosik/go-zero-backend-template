# ADR 009 — Ordinary Go repository and boundary enforcement

## Decision

Organize the repository as one ordinary Go module with strict automated architectural boundaries rather than custom meta-tooling:

* **Portable platform packages:** Shared platform packages must compile and pass standalone unit tests without Docker or test-harness imports so adopting products can copy them cleanly ([ADR 003](003-distribution.md)).
* **Isolated examples:** Reference services demonstrate real callers, contracts, SQL migrations, and business policies without cross-importing one another.
* **Automated boundary checks:** Enforce import isolation (no platform → example or platform → harness dependencies), registered test build tags, banned module rules, and clean cross-platform compilation through repository checks.
* **Process side-effect isolation:** Keep dependencies with process-wide side effects (such as signal-owning server runtimes, broker clients, or migration DDL runners) separated by package so producers, one-shot recovery tools, and stateless APIs link only what they actually use.
* **Strict test verification:** Separate fast default tests from opt-in integration and live-provider suites; reject silent test skips, empty package runs, and incomplete test executions in CI.

## Consequences

* Repository-wide checks catch cross-package regressions reliably without brittle custom test-selection heuristics, while Markdown-only changes can take a fast documentation-lint path.
* Green local and CI runs prove only the exercised synthetic boundaries; production artifacts, providers, and deployment rollouts remain the adopting product's responsibility ([ADR 007](007-release.md)).
