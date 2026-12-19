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
	"testing"
)

func TestContainers(t *testing.T) {
	t.Run("orders/isolated", func(t *testing.T) {
		if os.Getenv("OMIT_PROBE") == "" {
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
            for omit, ids in (("", ["orders/isolated"]), ("yes", ["orders/isolated"]),
                              ("", ["orders/isolated", "other/other"])):
                with self.subTest(omit=omit, ids=ids):
                    plan = {"targets": [{"id": name} for name in ids]}
                    (root / "plan.json").write_text(json.dumps(plan))
                    result = subprocess.run(["bash", DRIVER, "runtime", root], cwd=root,
                                            env=os.environ | {"GOWORK": "off", "OMIT_PROBE": omit},
                                            capture_output=True, text=True)
                    self.assertIn("--- PASS: TestContainers ", result.stdout)
                    if omit or len(ids) != 1:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn("TestContainers outcome", result.stderr)
                    else:
                        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
