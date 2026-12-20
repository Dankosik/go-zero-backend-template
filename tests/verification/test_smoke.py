from pathlib import Path
import json
import os
import subprocess
import tempfile
import unittest


DRIVER = Path("dev/smoke.sh").resolve()
PROBE = """package probe_test

import (
	"os"
	"strconv"
	"testing"
)

func TestContainers(t *testing.T) {
	t.Run(os.Getenv("PROBE_ID"), func(t *testing.T) {
		count, err := strconv.Atoi(os.Getenv("PROBE_COUNT"))
		if err != nil {
			t.Fatal(err)
		}
		for range count {
			t.Run("isolated", func(t *testing.T) {})
		}
	})
}
"""


class BatchResults(unittest.TestCase):
    def test_require_the_planned_probe_for_a_command_named_isolated(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            (root / "go.mod").write_text("module fixture.invalid/test\n\ngo 1.27.5\n")
            pkg = root / "dev/internal/probe"
            pkg.mkdir(parents=True)
            (pkg / "probe_test.go").write_text(PROBE)
            (root / "dev/images.sh").write_text('[[ $1 == image && $2 == orders/isolated ]]\n')
            target = "orders/isolated"
            cases = [
                ("runtime", [target], target, 1, True),
                ("verify", [target], target, 1, True),
                ("runtime", [target], target, 0, False),
                ("runtime", [target, "other/other"], target, 1, False),
                ("verify", ["other/other"], target, 1, False),
                ("runtime", ["orders"], "orders", 1, False),
                ("runtime", [target], target, 2, False),
                ("verify", [target], target, 2, False),
                ("smoke", [], target, 1, True),
                ("smoke", [], target, 0, False),
                ("smoke", [], target, 2, False),
            ]
            for action, ids, actual, count, success in cases:
                with self.subTest(action=action, count=count, ids=ids, actual=actual):
                    plan = {"targets": [{"id": name} for name in ids]}
                    (root / "plan.json").write_text(json.dumps(plan))
                    args = ["bash", DRIVER, action, target if action == "smoke" else root]
                    env = os.environ | {"GOWORK": "off", "PROBE_ID": actual, "PROBE_COUNT": str(count)}
                    result = subprocess.run(args, cwd=root, env=env, capture_output=True, text=True)
                    self.assertIn("--- PASS: TestContainers ", result.stdout)
                    if count == 2:
                        self.assertIn("--- PASS: TestContainers/orders/isolated/isolated#01 ", result.stdout)
                    if not success:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn("TestContainers outcome", result.stderr)
                    else:
                        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
