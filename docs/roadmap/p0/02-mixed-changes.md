# P0.2 Preserve checks across mixed changes

[Delivery roadmap](../../roadmap.md#p0-repair-the-first-development-loop) · [Hosted checks](../../../.github/workflows/README.md) · [Local verification](../../development/README.md#verify-a-change)

**Goal.** Adding a file to a change set must preserve the checks and scope already needed for every other file. Ordinary documentation edits keep the short path.

**Prerequisites.** No other P0 task. A establishes the checks that own each input. B uses that mapping to combine requirements. C needs the combined plan to exercise the actual runners. P0.1 supplies a useful additional Go control when available.

## A. Reproduce the loss and assign each input to a check

In [classify_changes](../../../dev/pr_gate.py), the fallback currently runs only when the entire diff selects nothing beyond secrets. Compare each path below alone and paired with `README.md`. At the roadmap revision each single path selects full Go tests, while the pair selects only secrets and docs.

| Input | Behavior to check |
| --- | --- |
| `deploy/postgres.sql`, `deploy/valkey.conf` | Bootstrap and store configuration reach the relevant [data checks](../../../tests/data.md). Distinguish bootstrap SQL from an owned migration. |
| `dev/policy/exceptions.json` | The [policy reader](../../../dev/security.py) evaluates the product’s or starter’s own decisions. |
| `dev/policy/contract-tests.txt` | The template checks its required process cases. |
| `dev/policy/data-tests.txt`, `dev/policy/messaging-tests.txt` | The matching suite consumes its inventory, including the applicable Messaging shards. |

**Decision to settle.** For each input identify what the PR can validate and what needs an existing deeper run. Compare [PR execution](../../../.github/workflows/ci.yml) with [deep selection](../../../dev/main_guard.py) and [the jobs it starts](../../../.github/workflows/main-deep.yml). Products omit the template inventories and deep workflow. Keep a conservative fallback where a PR has no specific owner. Passing ordinary Go tests alone cannot certify SQL, runtime settings or a policy file.

**Accept.** Add a regression to [the selector tests](../../../tests/verification/test_pr_gate.py) that fails on the current loss of coverage. Check the owning stage for each row. Use both modes for shared paths and actual [export contents](../../../dev/generator/project.go) for product integration.

## B. Combine coverage before deriving the execution plan

- Accumulate each path’s requirements, including fallback for an unrecognized input even when another file already selected a check. A broader check may subsume a narrower one only when it covers the same work.
- Preserve full versus scoped Go testing, reverse importers, tagged lint, migrations, compatibility checks, Docker targets and the tools and caches needed by the combined plan. Run each selected phase once.
- Keep template-only jobs out of products. Preserve the existing draft policy and the distinction between ordinary Markdown and inputs with another owner.

**Accept.** Pair each row with README in both orders. Cover a repeated path, a deletion, an unknown file mixed with a Go edit, a workflow change, two service image targets and a module change plus a scoped edit. A full test selection stays full. A shared image input still covers every target. Ordinary README-only changes run secrets and docs without Go or Docker. Preserve existing behavior for an empty comparison.

## C. Verify real diffs and failure reporting

Use isolated Git histories in the starter and an exported product. Run `python3 -IB tests/verification/test_pr_gate.py` in the starter. For a committed comparison run `python3 -IB dev/pr_gate.py plan "$BASE"` and `python3 -IB dev/pr_gate.py run "$BASE"`, where `BASE` is the prior commit. Compare with the same uncommitted edits using `--allow-dirty` for the supported local checks.

**Accept.** Exercise a valid and a deliberately broken input for each affected check family. Confirm that the selected owner actually rejects the defect with and without the README edit. Verify a deferred check at its own layer. Restore the input and see the control pass. Document any change in PR versus post-merge coverage in the workflow guide. Leave automatic revert policy and unrelated CI consolidation to the [maintenance plan](../../roadmap.md#maintenance-and-experiments).
