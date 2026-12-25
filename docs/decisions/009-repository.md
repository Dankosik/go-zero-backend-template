# ADR 009 — Check examples as ordinary Go packages

## Decision

* **Ordinary builds and fixtures:** Keep [examples](../../examples/README.md) visible to `go build ./...` and `go test ./...`. Examples own contracts, commands, and logic; [platform packages](../../internal/platform/README.md) carry portable tests. Keep disposable dependencies and fault injection in integration tests and [shared fixtures](../../tests/fixtures/).
* **Import boundaries:** Enforce Go `internal` visibility and [`check_boundaries.go`](../../dev/check_boundaries.go) so examples stay independent, shared code imports no app or harness packages, and native plus Linux amd64 builds pass.
* **Side-effect isolation:** Even when [adopting the full library](003-distribution.md), producers enqueue without broker clients, DDL stays in migrators, and one-shot recovery owns [signal handling](006-observability.md) free of `core/proc`. Isolate dependencies with process-wide effects when only some callers need them.
* **Verification scopes:** See [workflows](../../.github/workflows/README.md) for CI profiles, sharding, and the Markdown-only fast path. Default tests run loopback contracts; `-tags=integration` adds disposable dependencies and [adoption](../../tests/adoption/invitations_adoption_test.go); `keycloak` stays reserved for browser/provider runs. [`check_no_skip.py`](../../dev/check_no_skip.py) rejects failures, incomplete runs, skips, and empty runs.

## Consequences

* Non-Markdown edits re-test unaffected Go packages, avoiding brittle test selection while keeping Markdown-only PRs fast. Green PRs leave Docker integration, [image smoke](010-build.md), and provider runs to separate workflows.
* Nonempty runs alone prove no behavior—check the [owning test](../../tests/README.md#test-ownership) and its failure condition. Use [mounted tests](../../examples/standalone/internal/handler/operation_test.go) for routes and [loopback processes](../../tests/contract/foundation_test.go) for readiness, outage, and drain: isolate anonymous listeners, inspect raw probe responses without redirects or failure suppression, poll startup readiness, and test operations separately. [Product owners](007-release.md) verify their artifacts and rollouts.
