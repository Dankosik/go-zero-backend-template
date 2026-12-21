# ADR 009 — Check examples as ordinary Go packages

## Decision

Keep [examples](../../examples/README.md) visible to `go build ./...` and `go test ./...`. Each example owns its contracts, commands and business decisions. The platform supplies [reusable packages](../../internal/platform/README.md). Place disposable dependencies and fault injection in integration tests and [shared fixtures](../../tests/fixtures/). Portable tests must also travel with their packages.

Use Go's `internal` visibility and [dependency checks](../../dev/check_boundaries.go) to keep examples independent and harness code out of portable packages. Check both native and Linux amd64 builds. Select database migration code explicitly in migration commands. A publication producer needs the ability to record work, while the relay owns the broker client.

The [workflows](../../.github/workflows/README.md) run a common Docker-free check for pull requests and merge groups. Ordinary tests include loopback process contracts. The `integration` tag adds disposable dependencies and [independent product adoption](../../tests/adoption/invitations_adoption_test.go). Reserve `keycloak` for explicit browser and provider verification. [Check test events](../../dev/check_no_skip.py) for failures, missing completion, skipped tests and empty runs.

## Consequences

The common check spends time on unaffected packages but removes the need to classify mixed changes or maintain an inventory of every test. A nonempty run alone cannot prove a particular behavior survived. Review the [owning test](../../tests/README.md#test-ownership) and observe its failure condition when changing an operation. A green PR leaves Docker integration, the [image smoke](010-build.md) and real provider checks to their separate runs.

Use [mounted tests](../../examples/standalone/internal/handler/operation_test.go) for route behavior and [loopback processes](../../tests/contract/foundation_test.go) for readiness, outage and drain. Keep anonymous listeners isolated. A probe must see the actual response without following redirects or suppressing repeated failures. Poll readiness during startup and exercise the business operation separately. [Product owners](007-release.md) verify their own artifacts and rollout combinations.
