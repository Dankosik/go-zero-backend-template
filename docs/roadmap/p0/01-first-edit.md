# P0.1 Verify the first business edit

[Delivery roadmap](../../roadmap.md#p0-repair-the-first-development-loop) · [File ownership](../../../dev/README.md#file-ownership) · [Check selection](../../../.github/workflows/README.md)

**Goal.** A developer who changes only the first HTTP operation sees a failure for the wrong answer and a pass for the correct one. A successful build without tests must be reported accurately.

## Exercise the first edit

In an isolated checkout with [development tools](../../development/README.md#set-up-the-tools), change only [Double](../../../services/standalone/internal/logic/doublelogic.go). Compare the selected packages with the actual test output.

```sh
BASE=$(git rev-parse HEAD)
python3 -IB dev/pr_gate.py plan --allow-dirty "$BASE"
python3 -IB dev/pr_gate.py run --allow-dirty "$BASE"
```

[The mounted operation test](../../../services/standalone/internal/handler/operation_test.go) checks HTTP 200 and `{"result":10}` for `{"value":5}`. A multiplier of 3 must fail on 15 versus 10. Run the same control in the [independent module](../../development/README.md#use-a-pattern-in-a-product).

## Protect the result

The [service inventory](../../../dev/policy/service-tests.json) identifies the required case independently of the test file. If the operation changes, adapt its assertion and the inventory together. Regenerating bindings must preserve the test and the edited logic.

[Result checks](../../../tests/verification/test_pr_gate.py) distinguish a package with zero tests from a missing required case. A skipped named test, an unrelated pass in place of the required case, an incomplete result stream or a failing process cannot satisfy the gate.
