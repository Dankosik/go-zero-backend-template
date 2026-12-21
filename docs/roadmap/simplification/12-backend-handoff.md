# S12 — Reduce release machinery to the backend handoff

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** Deliver an independently buildable server, the exact application inputs an operator needs and evidence of the behavior actually checked. Keep provisioning and deployment with the infrastructure owner.

## Current checks

Follow [ADR 007](../../decisions/007-release.md) and the [handoff guide](../../operations/release.md). Compare a stateless server with a database owner. Keep grants, migration identity and verification queries with their owner. Infrastructure provisioning, credentials, signing, deployment and promotion require independent authorization.

[Original task and baseline](https://github.com/Dankosik/go-zero-backend-template/blob/3beb9adac128105c42d15b5507f4b24c1a3def1a/docs/roadmap/simplification/12-backend-handoff.md)

## Acceptance

1. Build a chosen server and run its real image. Verify startup, normal operation, failure and termination. Inspect the artifact identity, expected role, migration inputs where applicable and runtime dependencies.
2. An unrelated example cannot require its stores or secrets for this server. Changing a shared input still selects affected callers. Introduce a mismatched artifact, role or migration input in isolation and confirm the surviving check rejects it.
3. If an offline path survives, verify the intact package and reject an altered copy. If retired, no recipe, workflow or verifier still depends on it. Keep application notices and third-party source requirements intact.
4. The recipient can identify what to run, configure, monitor and recover without reconstructing the starter. State the tested scope, deployment prerequisites and any evidence still owed by a provider or operator. Keep promotion decisions separate.
