# Contributing to the template

[Product vision](../vision.md) · [Architecture](../architecture/README.md) · [Decisions](../decisions/README.md)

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

* **Start from the call site:** Trace one user action (decision, guarantee, recovery) against native APIs before adding an abstraction; trace the same failure across two distinct callers before extracting into the shared platform library, keeping domain outcomes and divergent failure policies local.
* **Weigh total cost:** Extract shared code only when saved work outweighs added dependencies, tests, and maintenance. Respect process seams (for example, keep one-shot recovery commands free of server signal-handling dependencies).
* **Delete obsolete paths:** The template has no backward-compatibility obligation ([ADR 003](../decisions/003-distribution.md)); remove superseded code, config, tests, CI rules, and docs completely.

### Code, contracts, and documentation rules

* Prefer go-zero conventions and native libraries; document missing guarantees before working around or duplicating framework behavior.
* Express invariants through clear names, types, and falsifiable tests, and architectural rationale in `docs/`; keep handwritten Go source and tests free of comments except required tool directives.
* Never hand-edit generated contract bindings; edit the contract source, regenerate cleanly, and verify a clean second pass. Preserve applied migration history in adopting products.
* Keep documentation strictly high-level and durable: update ADRs or architectural docs when high-level contracts, boundaries, or recovery models change, without adding links to source files, Go symbols, versions, or test inventories.

### Test design and placement

Give every invariant one clear owner at the real boundary that makes the promise. Keep a test only if a plausible bug in handwritten production code turns it red and would slip past the owning layer:

* **Platform packages:** Own standalone, Docker-free contracts so every platform package passes untagged unit tests when copied out into a product; never import test harnesses or cross-service flows. Co-located test-only helper packages inside a platform subtree may be imported only by tests, never by production packages.
* **Reference examples:** Own example business rules, SQL schemas, role grants, and wiring without duplicating platform-package test matrices.
* **Cross-boundary suites:** Own cross-process, authentication, contract, resilience, and end-to-end verification (end-to-end tests exercise real processes rather than direct database shortcuts).
* **Adoption suites:** Own source-copy, module-rewrite, regeneration, and container-boundary checks.
* **Falsifiable assertions:** Pair every negative or refusal test with a positive control so an unconditional refusal cannot pass silently; test redaction with realistic secret canaries across error, panic, and unmatched-route paths.
* **Real seams and deterministic waits:** Exercise real transport and database boundaries rather than internal mocks; share disposable containers per integration package with isolated data; synchronize asynchronous states via explicit barriers or state polling rather than fixed sleeps.
* **No silent skips:** Use only registered build tags and verify that every targeted test suite runs without skips or empty selections.
