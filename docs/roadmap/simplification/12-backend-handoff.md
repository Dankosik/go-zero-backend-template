# S12 — Reduce release machinery to the backend handoff

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** Deliver an independently buildable server, the exact application inputs an operator needs and evidence of the behavior actually checked. Keep provisioning and deployment with the infrastructure owner.

**Requires.** Assess consumers immediately using [ADR 007](../../decisions/007-release.md). [S03](03-command-inventory.md) supplies the command and role inventory. [S09](09-repository-checks.md) removes the generated-product receipt. Evaluate the remaining handoff on [S10](10-remove-generator.md)’s build against [S11](11-recovery-scope.md)’s recovery obligations. No live deployment is required.

## Scope the deliverable

- Follow `just candidate` and `just verify-evidence` through `.github/workflows/candidate.yml`, `dev/ci.sh`, `dev/evidence.py`, `dev/images.sh`, `dev/security.py`, `dev/migrations.py` and `tests/compatibility/`. Compare the [offline package](../../operations/release.md) with the needs of a user taking source and an operator receiving an image.
- Separate a service’s inputs, shared runtime changes and related database commands from unrelated targets and the full repository rehearsal. A routine backend handoff should require only applicable work. Keep whole-repository verification where it protects shared changes.
- Remove checks or legacy formats maintained solely for previous template versions. Retain artifact identity, actual migration and role checks, relevant notices, secret hygiene and applicable dependency and image checks. A build or scan cannot stand in for deployment approval.
- Keep the backend’s listener and health contract, configuration and trust inputs, grants, application dashboards, alert rules and recovery guidance. Identify the resources, secrets, certificates and operational controls the infrastructure repository must supply. Do not provision or deploy anything here.

**Decision.** Is there a concrete offline recipient or a required distribution obligation? If yes, keep the minimum verifiable transfer and test its reader. If no, remove redundant packaging, rehearsal-only infrastructure, dispatch inputs and their consumers together. Do not require past starter compatibility or lose proof required for artifacts actually distributed.

**Starting check.** Compare `tests/compatibility/test_release.py` and the candidate checks in `tests/compatibility/verify_candidate.py` with the actual image and migration inputs. Include a service with no database and a database owner so a change cannot silently drop required migration evidence.

## Acceptance

1. Build a chosen server and run its real image. Verify startup, normal operation, failure and termination. Inspect the artifact identity, expected role, migration inputs where applicable and runtime dependencies.
2. An unrelated example cannot require its stores or secrets for this server. Changing a shared input still selects affected callers. Introduce a mismatched artifact, role or migration input in isolation and confirm the surviving check rejects it.
3. If an offline path survives, verify the intact package and reject an altered copy. If retired, no recipe, workflow or verifier still depends on it. Keep application notices and third-party source requirements intact.
4. The recipient can identify what to run, configure, monitor and recover without reconstructing the starter. State the tested scope, deployment prerequisites and any evidence still owed by a provider or operator. Keep promotion decisions separate.
