"""Verify recipient access to full licensed source and retained reader evidence."""
import json
from pathlib import Path
import runpy
import subprocess
import tempfile
import unittest


gate = runpy.run_path("dev/evidence.py")


class Distribution(unittest.TestCase):
    def test_nested_modules_and_altered_source(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        target = "_tools/dev/migrate"
        notices = root / "notices" / target
        river = "github.com/riverqueue/river"
        deps = []
        for module in (river, river + "/riverdriver", river + "/riverdriver/riverpgxv5"):
            metadata = json.loads(subprocess.check_output(["go", "mod", "download", "-json", module]))
            deps.append({k: metadata[k] for k in ("Path", "Version", "Sum")})
            folder = Path(metadata["Dir"])
            for path in folder.rglob("*"):
                if path.is_file():
                    dest = notices / module / path.relative_to(folder)
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_bytes(path.read_bytes())

        def verify():
            files = gate["inventory"](root)
            report = dict(notices={target: dict(files=len(files), digests=files)})
            result = gate["check_distribution"](root, files, report, dict(target=target, dependencies=deps))
            self.assertEqual(result, files.keys())

        verify()
        driver = notices / river / "riverdriver/riverpgxv5"
        source = next(driver.glob("*.go"))
        raw = source.read_bytes()
        source.write_bytes(raw + b"\n")
        with self.assertRaisesRegex(ValueError, "source differs"):
            verify()
        source.unlink()
        with self.assertRaisesRegex(ValueError, "source differs"):
            verify()
        source.write_bytes(raw)
        verify()
        (driver / "LICENSE").unlink()
        with self.assertRaisesRegex(ValueError, "licensed source"):
            verify()


class Histories(unittest.TestCase):
    def test_command_reader_must_have_run(self):
        module = "example.org/tasks"
        targets = {"reminders/worker": dict(jobs=True, jetstream=True)}
        task = dict(sha256="sha256:" + "a" * 64)
        event = dict(sha256="sha256:" + "b" * 64, subject="reminders.created.v1",
                     type="reminder.v1", schema="urn:reminder:v1")
        report = dict(mode="product", rollback_authorized=False,
                      events=dict(status="pass", fixtures=dict(reminders_v1=event)),
                      jobs=dict(status="new_baseline", fixtures=dict(reminders_v1=task)))
        tests = [dict(status="pass", suite="ordinary", name=name,
                      package=module + "/services/reminders/cmd/worker")
                 for name in ("TestRetainedEvent", "TestRetainedTask")]

        def verify():
            gate["check_histories"](report, targets, dict(tests=tests), module)

        verify()
        for test in tests:
            for key, value in (("status", "skip"), ("package", module + "/services/other/cmd/worker")):
                before, test[key] = test[key], value
                with self.assertRaisesRegex(ValueError, "reader result"):
                    verify()
                test[key] = before
        report["jobs"] = dict(status="not_applicable")
        with self.assertRaisesRegex(ValueError, "jobs history"):
            verify()


if __name__ == "__main__":
    unittest.main()
