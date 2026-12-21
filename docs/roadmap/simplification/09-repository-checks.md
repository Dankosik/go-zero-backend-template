# S09 — Run repository checks without a generated-product pipeline

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** Verify the services and reusable code in this repository without a generated-product pipeline. A green check must still mean the selected behavior ran.

## Current checks

Compare the [workflows](../../../.github/workflows/README.md), [PR selector](../../../dev/pr_gate.py), [named result collector](../../../dev/verify.py) and [main checks](../../../dev/main_guard.py). Exercise [mixed changes](../../../tests/verification/test_pr_gate.py) and compare full and focused runs.

[Original task and baseline](https://github.com/Dankosik/go-zero-backend-template/blob/3beb9adac128105c42d15b5507f4b24c1a3def1a/docs/roadmap/simplification/09-repository-checks.md)

## Acceptance

- Compare a logic edit, a deleted test, an edited contract, an image input, SQL, a policy change and an unknown path alone and with README. Adding documentation never removes required coverage. Documentation alone retains its short path.
- Exercise the retained workflows locally where possible. Scoped packages without tests report zero. A missing, skipped or failing required assertion blocks success even with unrelated passing tests. Inspect the build-tagged packages and verify complete coverage across retained shards.
- The full check can finish without a generated checkout, product receipt or template history lookup for adoption. A deliberately broken operation, role or image remains detectable.
- Show that no required workflow, manual path or evidence verifier still waits on a removed job. Report actual hosted results separately from local plan checks.
