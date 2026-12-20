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
	t.Run("orders/isolated", func(t *testing.T) {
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
            for action, count, ids in (("runtime", 1, ["orders/isolated"]),
                                       ("verify", 1, ["orders/isolated"]),
                                       ("runtime", 0, ["orders/isolated"]),
                                       ("runtime", 1, ["orders/isolated", "other/other"]),
                                       ("runtime", 2, ["orders/isolated"]),
                                       ("verify", 2, ["orders/isolated"])):
                with self.subTest(action=action, count=count, ids=ids):
                    plan = {"targets": [{"id": name} for name in ids]}
                    (root / "plan.json").write_text(json.dumps(plan))
                    result = subprocess.run(["bash", DRIVER, action, root], cwd=root,
                                            env=os.environ | {"GOWORK": "off", "PROBE_COUNT": str(count)},
                                            capture_output=True, text=True)
                    self.assertIn("--- PASS: TestContainers ", result.stdout)
                    if count == 2:
                        self.assertIn("--- PASS: TestContainers/orders/isolated/isolated#01 ", result.stdout)
                    if count != 1 or len(ids) != 1:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn("TestContainers outcome", result.stderr)
                    else:
                        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
