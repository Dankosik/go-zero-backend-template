# Working on the template

## Product principles

**Help teams launch products faster by solving common microservice problems once.** Build a toolkit of tested, ready-to-use reference implementations. Keep useful patterns available even when individual products omit them.

Design from the service author's perspective. Developers should be able to select a capability, configure it and focus on business logic. The toolkit should handle the recurring work from local setup and testing through deployment, observability, recovery and upgrades.

Share implementations and generate service-specific wiring so fixes land in one place. Reject simplifications that force each service to rebuild the same infrastructure.

### Transactional Outbox

The service decides when to emit an event and what it means. This pseudocode illustrates the intended call site. See the [Outbox guide](internal/platform/outbox/README.md) for the current API.

```go
return db.Transaction(ctx, func(tx pgx.Tx) error {
    if err := orders.Create(ctx, tx, order); err != nil {
        return err
    }

    return outbox.Publish(ctx, tx, OrderCreated{OrderID: order.ID})
})
```

Here `Publish` records the obligation in the same transaction. If enqueueing fails, the order rolls back. After commit, the shared relay handles delivery and retries with the same event ID. Consumers must tolerate redelivery.

## Branches and parallel agents

* **Keep primary `main` read-only for development.** Check the root, `git status -sb` and `git worktree list`. Reuse your assigned checkout. For new work, run `git fetch origin main` and use `origin/main` or the explicitly assigned integration SHA as the base.
* **One branch and checkout per concurrent writer.** Prefer independent clones to avoid shared Git locks. After a local clone, point `origin` back to the server and fetch again. For linked worktrees use `git worktree add --no-track -b codex/<task> <sibling-path> <base>`. Isolate ports, Compose projects and databases. Readers may share a checkout.
* **Assign ownership before editing.** Specify each writer’s base SHA, branch, path and non-overlapping file scope. Assign shared contracts, generated bindings, migrations and module files to one writer per change. Integrate prerequisites first. Coordinate any overlap before continuing.
* **Only the owner syncs a branch.** Stage only your edits. Save progress in local commits. Never use `git stash` across linked worktrees or disturb another session’s changes.
* **Check drift** before final validation, PR creation and merge with `git fetch origin main` and `git rev-list --left-right --count origin/main...HEAD`. Rebase an outdated private branch before first push. On published or shared branches, merge the base for overlapping changes without rewriting history. Leave unrelated drift alone on open PRs.
* **Integrate related commits one at a time.** Return the SHA, changed paths, checks and gaps. Resolve conflicts in source contracts and regenerate affected bindings. The coordinator reruns affected checks on the combined tree. [Independent PRs](.github/workflows/README.md#merging-several-reviews) may proceed in parallel.
* **Publish and merge only when authorized.** Push with `git push origin HEAD:refs/heads/<branch>` without `-u`. Squash after required checks pass and verify the intended PR revision landed. Only the coordinator updates clean local `main` after fetching, using `git merge --ff-only origin/main`. From outside the task checkout, retire only your own clean, idle workspace and merged branch with the tool that created them.

## Repository guidance

Read the [project status](README.md), [ownership rules](docs/architecture/README.md) and [roadmap](docs/roadmap.md) before changing an affected module. The design describes planned behavior. Check the actual implementation and available commands before claiming support.

For Stage 4 work, start with the [Messaging design and implementation guide](docs/architecture/messaging/README.md). It maps the proposed transaction boundaries, recovery procedures, failure cases and release gates to their owners.

* Write project materials in English. Use names and tests to express invariants. Keep rationale in documentation. Avoid comments in handwritten Go and tests. Preserve tool directives and never edit generated files by hand.
* Prefer go-zero conventions and supported extension points. Keep reusable integration policy separate from service-owned business decisions. Do not copy a framework feature without documenting the missing guarantee.
* Preserve independent service releases and data ownership. Keep product generation free of reference shop dependencies and synthetic identities.
* Preserve editable scaffold files and migration history. Review generated changes against the contract source and test clean regeneration.
* Test changed behavior at the layer that can observe the effect. Use the [verification plan](tests/README.md) and implemented repository checks. Report what actually ran and any unverified claims.
* Update the owning document and [decision records](docs/decisions/README.md) when a contract, default or recovery procedure changes. Update roadmap status only with implementation evidence.
