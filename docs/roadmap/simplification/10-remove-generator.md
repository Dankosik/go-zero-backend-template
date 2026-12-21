# S10 — Remove the custom generator and its remaining dependencies

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** After deletion an agent can take, change, test and build a backend with ordinary Go and standard contract tools. No custom project, service or worker generation remains.

**Requires.** [S01](01-source-adoption.md) supplies the independent control. [S02](02-contract-generation.md) and [S03](03-command-inventory.md) supply the native tools, boundary checks and command inputs. [S04](04-http-and-rpc.md)–[S08](08-remove-installer.md) remove the runtime and installer dependencies. [S09](09-repository-checks.md) supplies repository verification without a generated-product phase. Merge any inseparable last consumers with their producer in the same change.

## Remove the whole dependency chain

| Surface | Required result |
| --- | --- |
| `dev/generator/`, `dev/templates/`, `dev/template.just`, `justfile` | Remove `new-project`, `add-service`, `add-worker`, template publication, generated registry construction and custom project rendering. Any retained contract recipe directly invokes standard tools. |
| `dev/internal/profile/`, service trees and product metadata | Delete distribution lists, scaffold hashes, export-only flags, `.foundation.json`, `.foundation-files.json`, `.foundation.lock` handling and unused `service.profile` data. Preserve real role, trust, migration and probe information with its owner. |
| Tooling, CI, images and reports | Remove hard-coded generator targets, imports, version probes, caches, tags, test names and dead failure messages. Verify callers in `dev/tools.sh`, `dev/security.py`, `dev/evidence.py`, `dev/ci.sh` and the workflows. Clean up dependencies only when unused. |
| Documentation | Update README, development, operations, test guides and policy references. Repair links from P0 and earlier plans to moved or removed files. Point users to working source examples. Keep only the instructions that can still be followed. |

**Decision.** Audit files before deleting by directory. Some contain real grants, test controls, contract configuration or import checks. Move those with their consumers. Remove compatibility aliases for retired commands. Do not introduce a replacement scaffolder, copy script or template updater.

**Starting check.** Search tracked files for `new-project`, `add-service`, `add-worker`, `dev/generator`, `dev/templates`, `.foundation` and `service.profile`. Include the actual `just --list` output and compare the affected command and test selections before and after the change.

## Acceptance

1. From a clean tree, inspect tracked callers of the old commands, paths and metadata, including dotfiles, CI, Docker inputs and test fixtures. Explain any surviving reference by an active requirement. Missing metadata must not cause the command or test inventory to become silently empty.
2. Repeat [S01](01-source-adoption.md) from scratch with a different module name. Disconnect the original checkout. Build, run the request and its negative control, edit the logic, regenerate contract outputs with standard tools and verify the edit survives.
3. Exercise the retained native, image and integration paths, including worker recovery, peer loss and a real database write. Validate local links and the selected PR checks. Show the resulting commands, observed outcomes and any unverified environment.
4. Keep the deletion reviewable. If a surviving behavior breaks, repair the missing owner or revert the coupled removal. Do not add a fallback to the retired implementation.

[S11](11-recovery-scope.md) and [S12](12-backend-handoff.md) close the separate recovery and handoff decisions. They can proceed alongside this work where their files are independent.
