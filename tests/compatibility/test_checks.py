"""Exercise required Messaging cases and the release check reader."""
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest


VERIFY = Path("dev/verify.py").resolve()
verify_checks = runpy.run_path("dev/evidence.py")["verify_checks"]


class MessagingChecks(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (self.root / "go.mod").write_text("module example.org/fixture\n\ngo 1.27.5\n")
        self.policy = self.root / "dev/policy/messaging-tests.txt"
        self.policy.parent.mkdir(parents=True)
        self.policy.write_text("tests/adoption/testdata/probe TestRequired/observed\n")
        self.source = self.root / "tests/adoption/testdata/probe/probe_test.go"
        self.source.parent.mkdir(parents=True)

    def run_probe(self, body, reject=None):
        self.source.write_text(
            '//go:build messaging\n\npackage probe\nimport "testing"\n'
            'func TestRequired(t *testing.T) {' + body + '}\n')
        with tempfile.TemporaryDirectory() as scratch:
            result = subprocess.run([sys.executable, "-IB", VERIFY, "test", "template", "messaging"],
                                    cwd=self.root, env=dict(os.environ, REPO_SCRATCH=scratch),
                                    capture_output=True, text=True)
            path = Path(scratch, "messaging.json")
            if reject:
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(reject, result.stderr)
                self.assertFalse(path.exists())
                return None
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(path.read_bytes())

    def test_omitted_failed_or_skipped_probe(self):
        self.run_probe("", "Missing required messaging tests")
        self.run_probe('t.Run("observed", func(t *testing.T) { t.SkipNow() })', "Unexpected skip")
        self.run_probe('t.Run("observed", func(t *testing.T) { t.FailNow() })', "messaging failed")

    def test_receipt_requires_same_case_and_revision(self):
        checks = self.run_probe('t.Run("observed", func(t *testing.T) {})')
        self.assertEqual(checks["suites"]["messaging"]["required"], self.policy.read_text().splitlines())
        identity = dict(tested="1" * 40, tree="2" * 40, base="3" * 40, run_id="17", attempt=2)
        (self.root / "inputs.json").write_text(json.dumps(dict(mode="template", **identity)))
        (self.root / "tools.json").write_text(json.dumps(dict(modules=["example.org/fixture"])))
        checks.update(identity, status="pass", plan="a" * 64,
                      phases=["plain", "source", "contracts", "data", "messaging", "product", "security", "images"])
        package = "example.org/fixture/tests/integration"
        for suite in ("ordinary", "race", "contract", "adoption", "data"):
            checks["suites"][suite] = dict(packages=[package])
            checks["tests"].append(dict(suite=suite, name="TestOther", package=package, status="pass"))
        checks["suites"]["data"]["required"] = ["TestOther"]

        def verify(receipt):
            (self.root / "checks.json").write_text(json.dumps(receipt))
            verify_checks(self.root, {"plan.json": "sha256:" + checks["plan"]},
                          dict(mode="template", **identity), sealed=True, stage="messaging")

        verify(checks)
        for key in identity:
            with self.subTest(field=key), self.assertRaisesRegex(ValueError, "mismatched checks"):
                verify(dict(checks, **{key: 1 if key == "attempt" else "4" * 40}))
        probe, = [case for case in checks["tests"] if case["name"] == "TestRequired/observed"]
        other = [case for case in checks["tests"] if case != probe]
        for bad in ([], [dict(probe, status="skip")], [dict(probe, package=package)]):
            with self.subTest(probe=bad), self.assertRaisesRegex(ValueError, "incomplete named messaging checks"):
                verify(dict(checks, tests=other + bad))


if __name__ == "__main__":
    unittest.main()
