# P0.1 Verify the first business edit

[Delivery roadmap](../../roadmap.md#p0-repair-the-first-development-loop) · [File ownership](../../../dev/README.md#file-ownership) · [Check selection](../../../.github/workflows/README.md)

**Goal.** A developer who changes only the first HTTP operation sees a failure for the wrong answer and a pass for the correct one. A successful build without tests must be reported accurately.

**Prerequisites.** No other P0 task. Use a committed starter, a disposable export and the [pinned development tools](../../development/README.md#set-up-the-tools). Start A and B independently. C needs A’s operation assertion and B’s result handling. P0.2 can change which checks run for mixed diffs independently.

## Reproduce the gap

Follow [the clean export instructions](../../../README.md#create-a-product) through `just add-service solo api`. Initialize Git in the export and commit the baseline. Make a behavior-preserving edit only to `services/solo/internal/logic/doublelogic.go`. Run the following in the product, then repeat for `services/standalone/internal/logic/doublelogic.go` in an isolated template checkout.

```sh
BASE=$(git rev-parse HEAD)
python3 -IB dev/pr_gate.py plan --allow-dirty "$BASE"
python3 -IB dev/pr_gate.py run --allow-dirty "$BASE"
```

At the roadmap revision the [PR gate](../../../dev/pr_gate.py) selects logic, handler and command through reverse imports. Go succeeds without named cases. [The result collector](../../../dev/verify.py) then reports `Missing terminal results`. In the template this can prevent the later process contracts from running. The product has no such later check.

## A. Give the developer an editable HTTP test

- Exercise the real Double handler with an HTTP request through the normal untagged Go suite. Assert the response value independently of the implementation. Keep it runnable without Docker, a broker, a database or a running peer.
- Follow [scaffold creation](../../../dev/generator/workers.go), [binding collection](../../../dev/generator/render.go) and [exported assets](../../../dev/generator/project.go). Keep the test editable. Preserve the separate image smoke probe. Cover the [Standalone reference](../../../services/standalone/internal/handler/doublehandler.go) in its existing checkout as well.
- Check peer-backed and store-backed exports for compatibility with the chosen test setup. Do not silently substitute a local calculation for a remote operation.

**Accept.** A fresh Solo test observes HTTP 200 and `{"result":10}` for `{"value":5}`. A second service name works without references to Solo or the starter module. Edit the test and logic, extend the API and regenerate twice. [TestAdopt](../../../tests/adoption/adoption_test.go) preserves both edits.

## B. Distinguish an empty package from missing evidence

Follow `run_go` and `resolve_go_scope` in [pr_gate.py](../../../dev/pr_gate.py) through `suite` in [verify.py](../../../dev/verify.py). Keep strict checks on named suites, test failures, incomplete streams, duplicate results and skipped tests.

**Accept.** A scoped run with only legitimate package-level no-test results and no required cases reports the packages and zero tests. A mix of tested and untested packages reports both. Empty output, an unfinished package, a nonzero process exit, a skipped named test and a missing required case each fail. An unrelated passing test cannot satisfy a named requirement. Extend [the result tests](../../../tests/verification/test_pr_gate.py) with real Go output where possible.

## C. Verify selection and execution together

**Decision to settle before integration.** Define how the reference and the fresh product establish which operation assertion is required, and how an adopter replaces it when retiring Double. The fast path currently passes an empty expected set. The [template service list](../../../dev/policy/service-tests.json) stays in the starter. Avoid hard-coding every future service name or freezing an editable example into the product forever.

**Accept.** Repeat the one-file diff in each checkout. The correct operation passes and the template reaches its process checks. In the disposable copy change only the multiplier to 3. The selected test fails on 15 versus 10, with the assertion visible in the gate output. Remove or skip the required case while leaving an unrelated pass and verify that the owning check fails. Restore the case and confirm the gate recovers. Document how an existing product adopts the editable test without overwriting user files.
