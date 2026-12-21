# S08 — Retire the component installer and template updates

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** An agent can bring a technical change into a product with edited files using an ordinary reviewed source change. Products own their copies and need no recorded template revision or automatic update protocol.

**Requires.** [S01](01-source-adoption.md) supplies the independent product used to check a selective fix. Installer-specific analysis can start immediately. Coordinate the shared Messaging test list with [S06](06-river-workers.md) and [S07](07-event-delivery.md). Do not wait for the full generator removal.

## Work

- Read `dev/component.py`, `dev/component.md` and `tests/adoption/component_test.go`. Remove installer-specific preview, patch generation, apply, return, provenance comparisons and compatibility assumptions. Retire only the metadata readers owned by the installer here. [S09](09-repository-checks.md) and [S10](10-remove-generator.md) remove the remaining verification and generator readers together with their callers.
- Separate `check-removal` from patch installation. The installer reads an operator-supplied JSON report. The real concern is whether stopping a writer, worker or reader would strand accepted work. Preserve the applicable operating guidance at the data or messaging owner. Do not create a replacement report format.
- Remove installer-only tests such as three-way recipe merges and stale patch digests, the corresponding policy entries and guides. Locate any role, migration or worker assertion that exists only inside `TestEditedComponent`. Move the assertion with its actual consumer before dropping the case.
- Replace installation instructions with one concrete [source adoption example](../../development/README.md#use-a-pattern-in-a-product). No update agent, central SDK, compatibility alias or second installer.

**Decision.** If the branch contains further installer or upgrade work, classify each behavioral change separately. Keep a useful runtime correction even when its installer entry point disappears. The test for safe product operations belongs beside the runtime behavior.

**Starting check.** Inspect `TestEditedComponent` in `tests/adoption/component_test.go`. Use its edited business rule, service settings and applied migration as controls for the ordinary source change. An installer round trip alone does not demonstrate correct application behavior.

## Acceptance

1. Take a small correction and its regression test into an independently edited product. Use different module paths and preserve a local business rule, configuration and applied SQL. The test distinguishes the original defect from the corrected behavior.
2. Repeat without access to the starter’s Git history. Build and exercise the product with no update command. Inspect the diff for unintended changes, especially policy exceptions and local credentials.
3. Show where an operator checks outstanding jobs, deliveries and quarantine before retiring an actual process. Template removal never implies deleting product data.
4. The retained suite runs without `TestEditedComponent`. No active workflow or guide invokes the removed installer. Do not delete the still-used exporter on this task.
