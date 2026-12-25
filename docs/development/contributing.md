# Contributing to the template

[Product principles](../../AGENTS.md#product-principles) · [Developer workflow](README.md) · [Verification plan](../../tests/README.md)

## Branches and parallel agents

### Start from an explicit base

* Verify repo root, `git status -sb`, and `git worktree list`; reuse your assigned checkout.
* New branch: `git fetch origin main`, then branch from `origin/main` or coordinator's integration commit. If starting in another checkout, read `AGENTS.md` and [product vision](../vision.md) in the task tree first.
* Isolate each concurrent writer on its own branch, checkout, ports, Compose project, and test DB (read-only agents may share). Prefer independent clones (re-point `origin` to remote and fetch) to avoid Git locks; for linked worktrees run `git worktree add --no-track -b codex/<task> <sibling-path> <base>`.
* Share a populated `.tools/bin` via `TOOLS_BIN` across sibling worktrees only when `go.mod`, `dev/tools/go.mod`, `dev/tools/go.sum`, and `dev/tools.sh` match identically.

### Coordinate changes

* Assign each writer base SHA, branch, checkout path, and owned files; give every shared contract, generated binding, migration, or module file one owner. Integrate prerequisites first; resolve overlap before editing.
* Keep parallel feature PRs out of `docs/roadmap.md`, `README.md`, and `examples/README.md` to avoid conflict-driven CI reruns; update shared summaries in one small Markdown-only PR after the wave lands.
* Only the branch owner syncs it. Stage only your files; commit WIP locally — **never** `git stash` across linked worktrees (shared stash). Leave other sessions' work untouched.
* Before validation, PR creation, and merge: run `git fetch origin main` and `git rev-list --left-right --count origin/main...HEAD`; check both sides for path overlap. Rebase outdated private branches before first push; on shared/published branches, merge the base on overlap (preserve published history); leave unrelated drift alone on open PRs.

### Integrate and clean up

* Return commit SHA, changed paths, executed checks, and gaps. Coordinator integrates related commits sequentially, reruns checks, resolves contract conflicts, and regenerates bindings; [independent PRs](../../.github/workflows/README.md#merging-several-reviews) merge in parallel.
* Authorized push: `git push origin HEAD:refs/heads/<branch>` (no `-u`).
* Authorized merge: `gh pr merge --auto --squash` (lands on `repository-required`), then verify the revision landed.
* Run targeted local integration tests for touched surfaces; let post-merge `Integration` run the full sharded suite on `main` unless shared platform packages or test harnesses changed.
* Only coordinator fast-forwards clean local `main` (`git fetch origin main` + `git merge --ff-only origin/main`). From outside the task checkout, retire only your own clean, idle workspace and merged branch using the tool that created them.

## Implementation and verification

Review [status](../../README.md), [ownership](../architecture/README.md), and [roadmap](../roadmap.md) before changing modules; verify code before claiming support. Messaging changes start with [Messaging](../architecture/messaging/README.md).

### Design and review for reuse

Apply [product principles](../../AGENTS.md#product-principles) with these checks:

* **Call site & second caller:** Trace one user action (decision, guarantee, recovery) vs the native API, then trace the same failure across two callers before extracting into `internal/platform`; keep distinct business outcomes and failure policies local.
* **Cost & process seams:** Weigh saved work against added deps, tests, and maintenance (no fixed caller count). Update [copy recipes](README.md#use-a-pattern-in-a-product) and adoption checks when extractions change them; keep process boundaries separate (e.g. recovery commands share logging without server signal handling).
* **Adoption & goal:** Link guide → code → example → test (reuse integration tests covering failure + recovery); separate product inputs from test harness. Flag remaining rebuild burden, challenge outdated requirements with evidence, and split out-of-scope proposals.

### Change and verify the implementation

* Prefer go-zero conventions/extension points; document missing guarantees before duplicating framework features; keep integration policy separate from business rules.
* Express invariants via names and tests, rationale in docs; **no comments in handwritten Go or tests** except tool directives.
* Never hand-edit generated files; preserve editable service files and migration history; verify source contracts and [clean regeneration](../../dev/README.md#file-ownership).
* Test once at the owning observable boundary ([test design and placement](../../tests/README.md#test-design-and-placement), [checks](README.md#verify-a-change)); report gaps.
* Update owning docs and [ADRs](../decisions/README.md) on contract, default, or recovery changes; update `docs/roadmap.md` only with implementation evidence.
