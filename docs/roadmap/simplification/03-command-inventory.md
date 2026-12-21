# S03 — Discover and build actual commands without export metadata

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** The repository identifies deployable commands, dependencies, probes and migration roles from the running application’s inputs. Removing export metadata must never turn off a check by making the command list appear empty.

**Requires.** No preceding task. Agree on contract paths with [S02](02-contract-generation.md) and on the build inputs needed by [S05](05-data-and-cache.md)–[S07](07-event-delivery.md). Their process tests can start independently.

## Work

- Trace `dev/repo/discover.go`, `data.go`, `packages.go` and `context.go` through `dev/internal/profile/`. The current code mixes export membership, generated-file hashes, command identity and database policy. Separate those responsibilities. Follow the same inputs into `dev/contracts.py`, `dev/migrate/manifest.go`, `dev/migrations.py`, the image build and probes.
- Prefer the existing module, Go commands, source contracts and owned configuration. Keep explicit facts that code cannot establish reliably, such as a worker’s lifecycle or database role. Eliminate redundant product selections, profiles and ownership hashes once no consumer needs them. Avoid a new registry that duplicates the file tree.
- Update the selection paths in `dev/pr_gate.py` and `dev/verify.py`. They currently consult `service.profile` when deciding which targets or tests exist. Keep applicable import boundaries from `dev/generator/boundaries.go` enforceable outside the generator, including test imports. Coordinate the remaining CI entry points with [S09](09-repository-checks.md).

**Decision.** Determine whether the repository still needs a custom inventory command for image and migration checks. Retain only the facts those consumers use. A copied product must be able to build directly with Go.

**Starting check.** Start with `just list-targets --json` and `go test -count=1 ./dev/repo ./dev/internal/profile`. Use the exported command cases only to learn what the new inventory must still identify. A one-shot recovery command can exist even when no serving command lists it as a peer.

## Acceptance

- Compare the actual Go entry points with the selected targets for the host and supported image build. Exercise the current `just list-targets --json`, build and smoke paths or their replacements on sources without export metadata. Verify Quotes pulls in Rates and Standalone remains independent. No unexpected tooling binary enters the runtime image.
2. Preserve `TestOneShotWorkerCase` in `dev/internal/profile/profile_test.go`. Allow a bounded recovery command with no features or with Inbox selected. Distinguish a ticker and reject classifying a jobs executor or relay as one-shot. Check the actual command, role and termination behavior.
- Introduce a missing peer, an undeclared store dependency, a mismatched database role and a forbidden cross-service import in isolated controls. Observe the responsible checks fail. A valid API edit still selects its operation test. A configuration edit still selects the correct image.

**Handoff.** Give [S09](09-repository-checks.md) and [S10](10-remove-generator.md) the surviving facts and their owners. Move each consumer in the same change as its input. Remove the old metadata writers only after their remaining callers move.
