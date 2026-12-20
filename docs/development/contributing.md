# Contributing to the template

[Product principles](../../AGENTS.md#product-principles) · [Developer workflow](README.md) · [Verification plan](../../tests/README.md)

## Branches and parallel agents

### Start from an explicit base

Check the repository root, `git status -sb` and `git worktree list`. Reuse your assigned task checkout. For a new branch, run `git fetch origin main` and start from `origin/main` or the explicit integration commit assigned by the coordinator.

Give each concurrent writer a separate branch and checkout. Prefer independent clones to avoid shared Git locks. After a local clone, point `origin` back to the server and fetch again inside the clone. For a linked worktree, use `git worktree add --no-track -b codex/<task> <sibling-path> <base>`. Isolate ports, Compose projects and test databases. Read-only agents can share a checkout.

### Coordinate changes

* Give each writer the base SHA, branch, checkout path and files they own. Give each shared contract, generated binding, migration or module file one owner. Integrate prerequisites first. Resolve overlapping assignments before editing.
* Only the branch owner syncs it. Stage only your changes. Save work in progress in local commits. Never use `git stash` across linked worktrees because they share the stash. Leave other sessions’ changes untouched.
* Before final validation, PR creation and merge, run `git fetch origin main` and `git rev-list --left-right --count origin/main...HEAD`. Inspect changed paths on both sides for overlap. Rebase an outdated private branch onto its agreed base before first push. On a shared or published branch, merge the base when changes overlap and preserve published history. Leave unrelated drift alone on open PRs.

### Integrate and clean up

Writers hand back the commit SHA, changed paths, checks and gaps. The coordinator integrates related commits one at a time and reruns affected checks on the combined tree. Resolve conflicts in source contracts and regenerate affected bindings. [Independent PRs](../../.github/workflows/README.md#merging-several-reviews) may proceed in parallel.

When publication is authorized, use `git push origin HEAD:refs/heads/<branch>` without `-u`. For an authorized merge, wait for required checks, squash and verify the intended PR revision landed. Only the coordinator updates a clean local `main` after fetching, using `git merge --ff-only origin/main`. From outside the task checkout, retire only your own clean, idle workspace and merged branch with the tool that created them.

## Implementation and verification

Before changing a module, review the [project status](../../README.md), [ownership rules](../architecture/README.md) and [roadmap](../roadmap.md). Check available commands and implementation before claiming support. For messaging changes, start with the [Messaging guide](../architecture/messaging/README.md) for transaction boundaries, failure cases and recovery responsibilities.

* Prefer go-zero conventions and supported extension points. Document the missing guarantee before duplicating a framework feature. Keep reusable integration policy separate from service-owned business decisions.
* Use names and tests to express invariants. Keep rationale in documentation. Avoid comments in handwritten Go and tests. Preserve tool directives.
* Preserve editable scaffold files and migration history. Never edit generated files by hand. Review changes against the contract source and test [clean regeneration](../../dev/README.md#file-ownership).
* Test changed behavior at the layer that can observe the effect. Use the [verification plan](../../tests/README.md) and [repository checks](README.md#verify-a-change). Report any gaps.
* Update the owning document and [decision records](../decisions/README.md) when a contract, default or recovery procedure changes. Update roadmap status only with implementation evidence.
