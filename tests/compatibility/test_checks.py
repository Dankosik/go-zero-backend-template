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
gate = runpy.run_path("dev/evidence.py")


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
        checks.update(identity, status="pass", plan="a" * 64,
                      phases=["plain", "source", "contracts", "data", "messaging", "product", "security", "images"])
        package = "example.org/fixture/tests/integration"
        for suite in ("ordinary", "race", "contract", "adoption", "data"):
            checks["suites"][suite] = dict(packages=[package])
            checks["tests"].append(dict(suite=suite, name="TestOther", package=package, status="pass"))
        checks["suites"]["data"]["required"] = ["TestOther"]

        def verify(receipt):
            (self.root / "checks.json").write_text(json.dumps(receipt))
            gate["verify_checks"](*gate["read_checks"](self.root), "example.org/fixture",
                                  {"plan.json": "sha256:" + checks["plan"]}, dict(mode="template", **identity),
                                  sealed=True, stage="messaging")

        verify(checks)
        for key in identity:
            with self.subTest(field=key), self.assertRaisesRegex(ValueError, "mismatched checks"):
                verify(dict(checks, **{key: 1 if key == "attempt" else "4" * 40}))
        probe, = [case for case in checks["tests"] if case["name"] == "TestRequired/observed"]
        other = [case for case in checks["tests"] if case != probe]
        for bad in ([], [dict(probe, status="skip")], [dict(probe, package=package)], [dict(probe, suite="race")]):
            with self.subTest(probe=bad), self.assertRaisesRegex(ValueError, "incomplete named messaging checks"):
                verify(dict(checks, tests=other + bad))
        for extra in (probe, dict(probe, suite="unknown"), dict(probe, package=package),
                      dict(probe, name=""), dict(probe, name="TestOther", status="fail")):
            with self.subTest(extra=extra), self.assertRaisesRegex(ValueError, "mismatched checks"):
                verify(dict(checks, tests=checks["tests"] + [extra]))
        for field in ("name", "package"):
            extra = probe | {field: 1}
            policy = dict(checks["suites"]["messaging"], packages=[probe["package"], 1])
            with self.subTest(field=field), self.assertRaises((ValueError, TypeError)):
                verify(dict(checks, suites=checks["suites"] | {"messaging": policy}, tests=checks["tests"] + [extra]))
        for suite in ("data", "messaging"):
            policy = checks["suites"][suite]
            for required in ([], policy["required"] * 2, ["TestMissing"]):
                with self.subTest(suite=suite, required=required), self.assertRaisesRegex(
                        ValueError, f"incomplete named {suite} checks"):
                    verify(dict(checks, suites=checks["suites"] | {suite: dict(policy, required=required)}))


if __name__ == "__main__":
    unittest.main()
