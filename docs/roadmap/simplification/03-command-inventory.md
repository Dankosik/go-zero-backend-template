# S03 — Discover and build actual commands without export metadata

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** The repository identifies deployable commands, dependencies, probes and migration roles from the running application’s inputs. Removing export metadata must never turn off a check by making the command list appear empty.

## Current checks

Run `just list-targets --json`, `go run ./dev/repo boundaries` and `go test -count=1 ./dev/repo ./dev/internal/profile`. Compare [discovery](../../../dev/repo/discover.go), [Linux inputs](../../../dev/repo/context.go), [migration admission](../../../dev/migrate/manifest.go) and [change selection](../../../dev/pr_gate.py).

[Original task and baseline](https://github.com/Dankosik/go-zero-backend-template/blob/3beb9adac128105c42d15b5507f4b24c1a3def1a/docs/roadmap/simplification/03-command-inventory.md)

## Acceptance

- Compare the actual Go entry points with the selected targets for the host and supported image build. Exercise the current `just list-targets --json`, build and smoke paths or their replacements on sources without export metadata. Verify Quotes pulls in Rates and Standalone remains independent. No unexpected tooling binary enters the runtime image.
- Preserve `TestOneShotWorkerCase` in `dev/internal/profile/profile_test.go`. Allow a bounded recovery command with no features or with Inbox selected. Distinguish a ticker and reject classifying a jobs executor or relay as one-shot. Check the actual command, role and termination behavior.
- Introduce a missing peer, an undeclared store dependency, a mismatched database role and a forbidden cross-service import in isolated controls. Observe the responsible checks fail. A valid API edit still selects its operation test. A configuration edit still selects the correct image.
