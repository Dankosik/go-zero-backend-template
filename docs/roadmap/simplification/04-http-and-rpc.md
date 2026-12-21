# S04 — Keep HTTP and RPC behavior visible without scaffolding

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** A first application edit, a broken HTTP response and a peer outage remain observable after the service scaffolds disappear. The tests should exercise actual handlers and processes, independently of the files a generator used to emit.

**Requires.** [S01](01-source-adoption.md) supplies the independent HTTP control. [S02](02-contract-generation.md) supplies regenerable transport bindings. Use [S03](03-command-inventory.md)’s target selection when integrating image checks. The request and outage cases can be prepared immediately.

## Work

- Start with `services/standalone/internal/handler/operation_test.go`, Quotes, Rates and `tests/contract/`. In `tests/adoption/adoption_test.go` separate checks of application behavior from checks of file creation, profile hashes and option parsing. Keep behavior checks near their actual owners. [S02](02-contract-generation.md) covers regeneration and [S09](09-repository-checks.md) owns the shared gate.
- Replace the generated processes in `tests/e2e/generated_readiness_test.go` with the smallest explicit application setup that exposes the same distinctions. Inspect `dev/templates/context.go.tmpl`, `api-double.go.tmpl` and `api-smoke.go.tmpl` before retiring them. Carry forward health and shutdown policy. Drop inference of a service’s business behavior from a method called Double.
- Compare with [Orders replay](../../../tests/e2e/README.md). Local replay checks actual access to saved decisions. A key parser or a configured but unused client cannot establish that capability.

**Decision.** Reuse Standalone and Quotes/Rates where they expose the behavior. Keep an additional fixture only if the existing applications cannot distinguish a required remote operation, an optional dependency or a database-dependent path. Do not start the P1 HTTP or authentication redesign here.

**Starting check.** Use `go test -count=1 -tags foundation ./tests/contract` for the process baseline. With the [Messaging prerequisites](../../../tests/messaging.md#reproduce-a-failure), compare `TestGeneratedReadiness` and `TestMessagingReadiness` in `./tests/e2e`.

## Acceptance

1. A logic-only edit selects the operation test. The normal request with value 5 returns 10. Changing the multiplier to 3 fails on 15 versus 10. Deleting a required case or replacing it with an unrelated pass still fails. A package that legitimately lacks tests can build.
2. Start a remote-only operation with the peer absent. Observe live 200, ready 503 and a bounded failure. Restore the peer, interrupt it and restore it again. Required calls recover without process replacement. A genuinely local operation still works without its unused peer.
3. Interrupt required database access. Only the affected serving path loses readiness. Separately, Orders can return an authorized saved result with Catalog down while new dependent work fails.
4. Exercise cancellation and drain with an active request. Verify the response and process exit using the [foundation checks](../../../tests/foundation.md). Keep ordinary tests Docker-free.

**Handoff.** Update required case names with the moved tests. Tell [S09](09-repository-checks.md) which checks replace adoption-only assertions and [S10](10-remove-generator.md) which HTTP or RPC templates have no remaining consumers.
