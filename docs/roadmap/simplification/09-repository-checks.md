# S09 — Run repository checks without a generated-product pipeline

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** Verify the services and reusable code in this repository without a generated-product pipeline. A green check must still mean the selected behavior ran.

**Requires.** [S02](02-contract-generation.md) supplies contract and tool checks. [S03](03-command-inventory.md) supplies command selection. [S04](04-http-and-rpc.md)–[S07](07-event-delivery.md) supply replacement checks and [S08](08-remove-installer.md) removes the installer cases. Trace the jobs early. Switch the check inventory when the new cases run.

## Work

- Follow `dev/product.sh` through `dev/ci.sh`, `dev/template_checks.py`, `dev/verify.py`, `dev/pr_gate.py`, `dev/main_guard.py` and `dev/evidence.py`. Identify useful controls hidden in the export path, including isolated builds, smoke effects, required test results and link checking. Reuse the narrowest existing owner.
- Retire the product-only verification jobs, receipt joining, obsolete mode switches, `verify-product`, product-only guides and associated cache or dispatch inputs. Trace `CI_PART`, `join_product`, `product.json`, `run_product` and `dev/policy/mode` into every reader, including migration and release checks. Keep verification and publication responsibilities separate.
- Align the [PR, main and deep jobs](../../../.github/workflows/README.md) with the surviving test owners. The Messaging split currently groups cases by package. Recheck both selections after moves. Collapse an empty split. A dummy test would conceal the loss of coverage.
- Remove the generated-product receipt from both the writer and the verifier in this change. Preserve checks of the selected application image, migration inputs and roles. [S12](12-backend-handoff.md) separately decides how much of the remaining offline transfer to keep.
- Preserve P0.1 and P0.2 in `tests/verification/test_pr_gate.py` and review `test_profiles.py`. Update documentation and actual invocation paths together.

**Decision.** Check manual and release callers before removing redundant selectors. If the exporter still reads a file, leave its physical deletion to [S10](10-remove-generator.md) or land the coupled changes together. Do not keep a second verification path for compatibility.

**Starting check.** Start with `python3 -IB tests/verification/test_pr_gate.py` and `python3 -IB tests/compatibility/test_checks.py`. Compare the plans and actual invocations for the same diff. Explicitly check the `repository-required` workflow, the main guard, both Messaging shards, the manual full run and the candidate workflow where retained.

## Acceptance

- Compare a logic edit, a deleted test, an edited contract, an image input, SQL, a policy change and an unknown path alone and with README. Adding documentation never removes required coverage. Documentation alone retains its short path.
- Exercise the retained workflows locally where possible. Scoped packages without tests report zero. A missing, skipped or failing required assertion blocks success even with unrelated passing tests. Inspect the build-tagged packages and verify complete coverage across retained shards.
- The full check can finish without a generated checkout, product receipt or template history lookup for adoption. A deliberately broken operation, role or image remains detectable.
- Show that no required workflow, manual path or evidence verifier still waits on a removed job. Report actual hosted results separately from local plan checks.
