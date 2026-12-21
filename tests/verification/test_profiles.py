"""Compare the actual local and hosted selectors on isolated Git histories."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

GATE = Path("dev/pr_gate.py").resolve()


class Profiles(unittest.TestCase):
    def setUp(self):
        work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.repo = work / "checkout"
        self.repo.mkdir()
        self.event = work / "event.json"
        self.env = os.environ | dict(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
                                     GIT_AUTHOR_NAME="Fixture", GIT_COMMITTER_NAME="Fixture",
                                     GIT_AUTHOR_EMAIL="checks@example.invalid", GIT_COMMITTER_EMAIL="checks@example.invalid",
                                     GITHUB_EVENT_PATH=str(self.event))
        for key in ("GITHUB_EVENT_NAME", "GITHUB_OUTPUT", "GITHUB_STEP_SUMMARY", "GIT_NO_REPLACE_OBJECTS"):
            self.env.pop(key, None)
        self.git("init", "-q", "-b", "main")
        self.git("config", "core.filemode", "true")
        (self.repo / "README.md").write_text("# Test\n")
        self.deleted = "services/standalone/internal/handler/operation_test.go"
        path = self.repo / self.deleted
        path.parent.mkdir(parents=True)
        path.write_text("package handler\n")
        self.base = self.commit()

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.repo, env=self.env, text=True).strip()

    def commit(self):
        self.git("add", "--all")
        self.git("commit", "-qm", "Fixture")
        return self.git("rev-parse", "HEAD")

    def plan(self, *args, reject=None):
        result = subprocess.run([sys.executable, "-IB", GATE, "plan", *args],
                                cwd=self.repo, env=self.env, capture_output=True, text=True)
        if reject:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(reject, result.stderr)
            return
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def test_committed_and_dirty_diffs_keep_scope_with_readme(self):
        for name, checks, full in (
            ("services/standalone/internal/logic/doublelogic.go", ["go", "process_contracts"], False),
            (self.deleted, ["go", "process_contracts"], True),
            ("api/http/standalone.api", ["contracts", "process_contracts"], False),
            ("services/rates/etc/rates.yaml", ["docker"], False),
            ("tests/adoption/testdata/notes/services/notes/migrations/00001_notes.sql", ["migrations"], False),
            ("dev/policy/exceptions.json", ["policy"], False),
            ("unknown.conf", ["go"], True),
        ):
            with self.subTest(path=name):
                self.git("checkout", "-q", "--detach", self.base)
                path = self.repo / name
                if name == self.deleted:
                    path.unlink()
                else:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text("fixture\n")
                dirty = self.plan("--allow-dirty", self.base)
                self.commit()
                single = self.plan(self.base)
                self.assertEqual(single["checks"], ["secrets", *checks])
                self.assertEqual(single["go_full_tests"], full)
                (self.repo / "README.md").write_text("# Edited\n")
                mixed_dirty = self.plan("--allow-dirty", self.base)
                self.commit()
                mixed = self.plan(self.base)
                self.assertEqual(mixed["checks"], ["secrets", "docs", *checks])
                for key in ("go_full_tests", "changed_go", "docker_targets", "needs_tools_cache", "needs_docker_cache"):
                    self.assertEqual(dirty[key], single[key])
                    self.assertEqual(mixed_dirty[key], single[key])
                    self.assertEqual(mixed[key], single[key])

    def test_pr_merge_and_original_git_objects(self):
        self.git("checkout", "-qb", "feature")
        (self.repo / self.deleted).unlink()
        head = self.commit()
        self.git("checkout", "-q", "main")
        self.git("merge", "-q", "--no-ff", "-m", "Merge", head)
        tested = self.git("rev-parse", "HEAD")
        pr = dict(base=dict(sha=self.base), head=dict(sha=head), draft=True)
        self.env.update(GITHUB_EVENT_NAME="pull_request", GITHUB_SHA=tested)
        self.event.write_text(json.dumps(dict(pull_request=pr)))
        self.assertEqual(self.plan()["checks"], ["secrets"])
        pr["draft"] = False
        self.event.write_text(json.dumps(dict(pull_request=pr)))
        hosted = self.plan()
        self.assertEqual(hosted["checks"], ["secrets", "go", "process_contracts"])
        self.assertEqual(hosted["checks"], self.plan(self.base)["checks"])
        self.git("replace", tested, self.base)
        self.assertEqual(self.git("show", "-s", "--format=%P", tested), "")
        self.assertEqual(self.plan(), hosted)
        pr["head"]["sha"] = self.base
        self.event.write_text(json.dumps(dict(pull_request=pr)))
        self.plan(reject="Stale PR merge or head")

    def test_manual_full_and_merge_group(self):
        (self.repo / "README.md").write_text("# Edited\n")
        tested = self.commit()
        self.env.update(GITHUB_EVENT_NAME="merge_group", GITHUB_SHA=tested)
        self.event.write_text(json.dumps(dict(merge_group=dict(head_sha=tested, base_sha=self.base))))
        self.assertEqual(self.plan()["checks"], ["secrets", "docs"])
        self.env.update(GITHUB_EVENT_NAME="workflow_dispatch")
        self.event.write_text(json.dumps(dict(inputs=dict(base=self.base))))
        manual = self.plan()
        self.assertEqual(manual["checks"], "full")
        self.assertEqual(manual["base"], self.base)
        self.assertEqual(manual["mise_tools"], "--locked")
        self.event.write_text(json.dumps(dict(inputs=dict(base=tested))))
        self.plan(reject="Refusing to compare the revision with itself")

    def test_embedded_or_executable_document(self):
        (self.repo / "README.md").chmod(0o755)
        self.commit()
        self.assertTrue(self.plan(self.base)["go_full_tests"])
        (self.repo / "guide.go").write_text(
            'package guide\n\nimport _ "embed"\n\n//go:embed README.md\nvar text string\n')
        base = self.commit()
        (self.repo / "README.md").write_text("# Updated\n")
        self.commit()
        self.assertTrue(self.plan(base)["go_full_tests"])


if __name__ == "__main__":
    unittest.main()
