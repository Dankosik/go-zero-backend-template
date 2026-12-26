# Contributing to nilshift

[Building a service](../building-a-service.md) · [Product vision](../vision.md) · [Architecture](../architecture/README.md) · [Decisions](../decisions/README.md)

## Branches and parallel agents

### Start from an explicit base

* Keep `main` read-only during development. Always fetch `origin/main` and branch from `origin/main` or an explicit coordinator integration commit.
* Isolate each concurrent writer on its own branch, worktree/checkout, local ports, container project, and test database (read-only agents may share a checkout).

### Coordinate changes

* Give each writer explicit ownership of its branch, checkout path, and changed files; assign every shared contract, generated binding, migration, or module file to a single owner.
* Only the branch owner syncs or rebases that branch. Stage only your own paths, commit work locally, and never use `git stash` across linked worktrees (stashes are shared).
* Check overlap against `origin/main` before validation, PR creation, and merge. Rebase private unpushed branches before first push; on published shared branches, merge the base when paths overlap to preserve history.

### Integrate and clean up

* Report commit SHA, changed paths, executed checks, and any unverified gaps.
* Push and merge only when explicitly authorized. After a PR merges, fast-forward clean local `main` and retire the clean merged worktree and local branch.

## Implementation and verification

### Design for reuse

* **Build bricks and chassis proactively, filtered by the overnight-agent test:** Expand the platform library ahead of upcoming products for common technical pipelines, repeatable multi-brick assembly, and frequent external SaaS adapters, keeping a package only when it saves an overnight agent from writing technical plumbing or missing a real failure mode ([ADR 001](../decisions/001-stdlib-foundation.md)).
* **Place new code in the right layer:**
  * **Layer 1 (independent standard bricks):** Isolated technical transports, storage/broker/cache clients, and thin SaaS adapters. Keep Layer 1 free of dependencies on Layer 2 or unrelated bricks so unused capabilities link zero bytes.
  * **Layer 2 (thin assembly chassis):** Repeatable multi-brick wiring (process lifecycles, receipt-based idempotency orchestration, outbox/inbox runners, fail-closed route guards) that removes boilerplate across services while keeping business-facing boundaries on standard Go types, introducing no custom engines, and preserving a direct escape hatch to Layer 1.
  * **Product services:** Domain rules, authorization policies, schemas, and divergent business failure semantics stay local to callers.
* **Revisit constraints before writing workarounds:** Follow the selection order (Go stdlib → mature library / official SDK → thin glue). When enforcing a local rule requires heavy adapters, reflection, or banning stdlib, challenge the rule before adding custom glue.
* **Weigh total cost and delete obsolete paths:** Respect process seams (keep one-shot migration commands isolated from long-running server lifecycles). nilshift has no backward-compatibility obligation to independent copies ([ADR 003](../decisions/003-distribution.md)). Remove superseded code, config, tests, CI rules, and docs completely.

### Code, contracts, and documentation rules

* Build directly on Go stdlib, mature libraries, and official SDKs; document concrete missing guarantees before adding thin platform glue.
* Express invariants through clear names, types, and falsifiable tests, and architectural rationale in `docs/`; keep handwritten source and tests free of comments except required tool directives.
* Never hand-edit generated OpenAPI or Protobuf bindings; edit the contract source, regenerate cleanly, and verify a clean second pass. Preserve applied migration history in adopting products.
* Keep documentation strictly high-level and durable: update ADRs or architectural docs when high-level contracts, boundaries, or recovery models change, without adding links to source files, Go symbols, versions, or test inventories.

### Test design and placement

Give every invariant one clear owner at the real boundary that makes the promise. Keep a test only if a plausible bug in handwritten production code turns it red and would slip past the owning layer:

* **Platform packages:** Own standalone, Docker-free contracts so every platform package passes untagged unit tests when copied out into a product; never import test harnesses or cross-service flows. Co-located test-only helper packages inside a platform subtree may be imported only by tests, never by production packages.
* **Verification examples:** Keep examples minimal and focused on proving platform contracts, wiring, schemas, role grants, and integration paths rather than duplicating platform-package test matrices or serving as an exhaustive copy-paste catalogue.
* **Cross-boundary suites:** Own cross-process, authentication, contract, resilience, and end-to-end verification (end-to-end tests exercise real processes rather than direct database shortcuts).
* **Adoption suites:** Own source-copy, module-rewrite, regeneration, and container-boundary checks.
* **Falsifiable assertions:** Pair every negative or refusal test with a positive control so an unconditional refusal cannot pass silently; test redaction with realistic secret canaries across error, panic, and unmatched-route paths.
* **Real seams and deterministic waits:** Exercise real transport and database boundaries rather than internal mocks; share disposable containers per integration package with isolated data; synchronize asynchronous states via explicit barriers or state polling rather than fixed sleeps.
* **No silent skips:** Use only registered build tags and verify that every targeted test suite runs without skips or empty selections.

### Mutation review

Use mutation testing to challenge assertions on handwritten platform code. Start with the changed lines. When only tests change, review the affected package. The regular test suites remain authoritative. Keep the mutation report advisory because package tests see only part of a cross-boundary contract.

* Establish a passing baseline and check that the report reached the intended code. Distinguish uncovered code, empty selections, timeouts and tool failures from a tested mutation.
* Replay a survivor against the suite that owns the promise, including dependent packages where appropriate. Add the smallest observable example only if a reachable defect still passes. Verify the original passes and the same mutation fails for the intended reason. Explain equivalent behavior instead of duplicating assertions or suppressing mutations.
* For changes to transaction order, SQL predicates, acknowledgements or defensive copies that the operators miss, introduce one fault in a disposable copy and exercise the real boundary. Keep this evidence separate from automated results.
