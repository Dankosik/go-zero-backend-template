"""Falsifiable tests for the composable PR gate, failure output capture, messaging shards and main-guard bisect."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "dev"))

import main_guard
import pr_gate
import verify


class ComposableSelection(unittest.TestCase):
    def test_all_markdown_paths_select_docs_only(self):
        for path in (
            "README.md",
            "docs/roadmap.md",
            "docs/architecture/messaging/README.md",
            "docs/architecture/messaging/delivery.md",
            "internal/platform/event/README.md",
            "api/README.md",
            "dev/templates/product.md",
        ):
            with self.subTest(path=path):
                plan = pr_gate.classify_changes("template", [("M", path)])
                self.assertEqual(plan["checks"], ["secrets", "docs"])
                self.assertFalse(plan["needs_go_cache"])
                self.assertFalse(plan["needs_tools_cache"])
                self.assertFalse(plan["needs_docker_cache"])
                self.assertEqual(plan["mise_tools"], "--locked gitleaks jq lychee")

    def test_mixed_edits_and_deletions_stay_composable(self):
        plan = pr_gate.classify_changes(
            "template",
            [
                ("M", "README.md"),
                ("A", "services/orders/internal/logic/order.go"),
                ("D", "services/quotes/internal/logic/old.go"),
            ],
        )
        self.assertEqual(plan["checks"], ["secrets", "docs", "go", "process_contracts"])
        self.assertTrue(plan["go_full_tests"])
        self.assertFalse(plan["flags"]["docker"])
        self.assertFalse(plan["flags"]["contracts"])
        self.assertFalse(plan["flags"]["migrations"])

    def test_new_stage5_service_does_not_require_hardcoded_policy(self):
        plan = pr_gate.classify_changes(
            "template",
            [("A", "services/orders/internal/logic/create_test.go")],
        )
        self.assertEqual(plan["checks"], ["secrets", "go", "process_contracts"])
        self.assertFalse(plan["go_full_tests"])
        self.assertTrue(plan["needs_go_cache"])
        self.assertFalse(plan["needs_tools_cache"])

    def test_platform_edit_runs_go_without_docker_or_contracts(self):
        plan = pr_gate.classify_changes(
            "template",
            [("M", "internal/platform/outbox/publication.go")],
        )
        self.assertEqual(plan["checks"], ["secrets", "go"])
        self.assertFalse(plan["flags"]["process_contracts"])
        self.assertFalse(plan["flags"]["docker"])

    def test_transport_platform_edit_includes_process_contracts(self):
        plan = pr_gate.classify_changes(
            "template",
            [("M", "internal/platform/web/server.go")],
        )
        self.assertEqual(plan["checks"], ["secrets", "go", "process_contracts"])

    def test_contract_and_migration_selection(self):
        proto_plan = pr_gate.classify_changes(
            "template",
            [("M", "api/proto/rates/v1/rates.proto")],
        )
        self.assertEqual(proto_plan["checks"], ["secrets", "contracts", "process_contracts"])
        self.assertTrue(proto_plan["needs_tools_cache"])
        self.assertIn("buf", proto_plan["mise_tools"])

        sql_plan = pr_gate.classify_changes(
            "template",
            [("A", "services/orders/migrations/00001_init.sql")],
        )
        self.assertEqual(sql_plan["checks"], ["secrets", "migrations"])
        self.assertTrue(sql_plan["needs_tools_cache"])

    def test_docker_selection_targets_service_or_all(self):
        cfg_plan = pr_gate.classify_changes(
            "template",
            [("M", "services/rates/etc/rates.yaml")],
        )
        self.assertEqual(cfg_plan["checks"], ["secrets", "docker"])
        self.assertEqual(cfg_plan["docker_targets"], ["rates/rates"])
        self.assertTrue(cfg_plan["needs_docker_cache"])

        df_plan = pr_gate.classify_changes(
            "template",
            [("M", "build/Dockerfile")],
        )
        self.assertEqual(df_plan["checks"], ["secrets", "docker"])
        self.assertEqual(df_plan["docker_targets"], ["*"])

    def test_product_mode_omits_template_only_checks(self):
        plan = pr_gate.classify_changes(
            "product",
            [
                ("M", "services/solo/internal/logic/doublelogic.go"),
                ("M", "dev/pr_gate.py"),
            ],
            has_migrations_tool=False,
        )
        self.assertNotIn("python_checks", plan["checks"])
        self.assertNotIn("process_contracts", plan["checks"])
        self.assertNotIn("migrations", plan["checks"])
        self.assertIn("go", plan["checks"])

    def test_golangci_edit_enables_lint_all(self):
        plan = pr_gate.classify_changes("template", [("M", ".golangci.yml")])
        self.assertTrue(plan["lint_all"])
        self.assertTrue(plan["go_full_tests"])


class GoScopeResolution(unittest.TestCase):
    def test_isolated_service_does_not_pull_unrelated_service(self):
        cwd = os.getcwd()
        os.chdir(ROOT)
        try:
            scope = pr_gate.resolve_go_scope(
                [("M", "services/standalone/internal/logic/doublelogic.go")],
                go_full_tests=False,
            )
            self.assertIn("./services/standalone/internal/logic", scope["test_pkgs"])
            self.assertIn("./services/standalone/internal/handler", scope["test_pkgs"])
            self.assertIn("./services/standalone/cmd/standalone", scope["test_pkgs"])
            self.assertNotIn("./services/rates/internal/logic", scope["test_pkgs"])
            self.assertEqual(scope["plain_lint_pkgs"], ["./services/standalone/internal/logic"])
        finally:
            os.chdir(cwd)

    def test_shared_web_platform_pulls_importing_services(self):
        cwd = os.getcwd()
        os.chdir(ROOT)
        try:
            scope = pr_gate.resolve_go_scope(
                [("M", "internal/platform/web/json.go")],
                go_full_tests=False,
            )
            self.assertIn("./internal/platform/web", scope["test_pkgs"])
            self.assertIn("./services/standalone/internal/handler", scope["test_pkgs"])
            self.assertIn("./services/quotes/internal/handler", scope["test_pkgs"])
        finally:
            os.chdir(cwd)

    def test_tagged_contract_file_lints_with_foundation_tag(self):
        cwd = os.getcwd()
        os.chdir(ROOT)
        try:
            scope = pr_gate.resolve_go_scope(
                [("M", "tests/contract/peer_test.go")],
                go_full_tests=False,
            )
            self.assertEqual(scope["tagged_lint_pkgs"].get("foundation"), ["./tests/contract"])
            self.assertEqual(scope["plain_lint_pkgs"], [])
            self.assertEqual(scope["test_pkgs"], [])
        finally:
            os.chdir(cwd)


class MessagingShardsAndFailureOutput(unittest.TestCase):
    def test_messaging_shards_partition_inventory_exactly(self):
        cwd = os.getcwd()
        os.chdir(ROOT)
        try:
            full = verify.messaging_tests()
            core = verify.messaging_tests("core")
            exports = verify.messaging_tests("exports")
            self.assertEqual(set(core) & set(exports), set())
            self.assertEqual(set(core) | set(exports), set(full))
            self.assertTrue(all(line.split()[0] in {"tests/adoption", "tests/integration"} for line in exports))
        finally:
            os.chdir(cwd)

    def test_suite_failure_prints_assertion_detail_and_summary(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            (root / "go.mod").write_text("module example.org/faildemo\n\ngo 1.27.5\n")
            (root / "demo_test.go").write_text(
                'package faildemo\nimport "testing"\n'
                'func TestBroken(t *testing.T) { t.Fatalf("expected 42, got 99") }\n'
            )
            summary = root / "summary.md"
            scratch = root / "scratch"
            scratch.mkdir()
            proc = subprocess.run(
                [
                    sys.executable,
                    "-IB",
                    "-c",
                    f"import sys; sys.path.insert(0, {str(ROOT / 'dev')!r}); import verify; verify.suite('demo', ['./...'], set())",
                ],
                cwd=root,
                env=os.environ | dict(REPO_SCRATCH=str(scratch), GITHUB_STEP_SUMMARY=str(summary)),
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("expected 42, got 99", proc.stderr)
            self.assertIn("demo failed in example.org/faildemo TestBroken", proc.stderr)
            self.assertIn("expected 42, got 99", summary.read_text())


class MainGuardBisectAndDeepPlan(unittest.TestCase):
    def test_find_culprit_isolates_breaking_commit(self):
        with tempfile.TemporaryDirectory() as work:
            repo = Path(work, "repo")
            repo.mkdir()
            env = os.environ | dict(
                GIT_CONFIG_GLOBAL=os.devnull,
                GIT_CONFIG_NOSYSTEM="1",
                GIT_AUTHOR_NAME="Test",
                GIT_COMMITTER_NAME="Test",
                GIT_AUTHOR_EMAIL="test@example.invalid",
                GIT_COMMITTER_EMAIL="test@example.invalid",
            )

            def git(*args):
                return subprocess.check_output(["git", *args], cwd=repo, env=env, text=True).strip()

            git("init", "-q", "-b", "main")
            (repo / "state.txt").write_text("ok\n")
            git("add", "state.txt")
            git("commit", "-qm", "base")
            base = git("rev-parse", "HEAD")

            for i in range(1, 7):
                if i == 4:
                    (repo / "state.txt").write_text("broken\n")
                else:
                    (repo / f"f{i}.txt").write_text(f"{i}\n")
                git("add", "--all")
                git("commit", "-qm", f"commit-{i}")
                if i == 4:
                    expected_culprit = git("rev-parse", "HEAD")

            head = git("rev-parse", "HEAD")
            result = main_guard.find_culprit(
                base,
                head,
                test_cmd="grep -qx ok state.txt",
                repo_root=str(repo),
            )
            self.assertEqual(result["culprit_sha"], expected_culprit)
            self.assertEqual(result["culprit_subject"], "commit-4")
            self.assertEqual(result["commits_in_range"], 6)

    def test_deep_plan_skips_unrelated_suites(self):
        docs_only = main_guard.classify_deep(["README.md", "docs/roadmap.md"])
        self.assertFalse(any(docs_only.values()))

        pg_only = main_guard.classify_deep(["internal/platform/postgres/pool.go"])
        self.assertTrue(pg_only["run_data"])
        self.assertFalse(pg_only["run_messaging"])
        self.assertFalse(pg_only["run_product"])
        self.assertTrue(pg_only["run_images_security"])

        svc_only = main_guard.classify_deep(["services/quotes/internal/logic/quotelogic.go"])
        self.assertFalse(svc_only["run_data"])
        self.assertFalse(svc_only["run_messaging"])
        self.assertFalse(svc_only["run_product"])
        self.assertTrue(svc_only["run_images_security"])


if __name__ == "__main__":
    unittest.main()
