"""Falsifiable tests for the composable PR gate, failure output capture, messaging shards and main-guard bisect."""
from contextlib import chdir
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
    def test_policy_and_store_owners_survive_readme_in_either_order(self):
        readme = ("M", "README.md")
        for path, check, deep in (
            ("deploy/postgres.sql", "go", {"run_data", "run_messaging", "run_images_security"}),
            ("deploy/valkey.conf", "go", {"run_data", "run_images_security"}),
            ("dev/policy/exceptions.json", "policy", {"run_images_security"}),
            ("dev/policy/contract-tests.txt", "process_contracts", set()),
            ("dev/policy/data-tests.txt", "go", {"run_data"}),
            ("dev/policy/messaging-tests.txt", "go", {"run_messaging"}),
        ):
            change = ("M", path)
            for entries in ([change], [change, readme], [readme, change]):
                with self.subTest(path=path, entries=entries):
                    jobs = main_guard.classify_deep([name for _, name in entries])
                    self.assertEqual({name for name, run in jobs.items() if run}, deep)
                    plan = pr_gate.classify_changes(entries)
                    docs = ["docs"] if readme in entries else []
                    self.assertEqual(plan["checks"], ["secrets", *docs, check])
                    self.assertEqual(plan["go_full_tests"], check == "go")
                    self.assertEqual(plan["needs_go_cache"], check != "policy")
                    self.assertFalse(plan["needs_tools_cache"])
                    self.assertFalse(plan["needs_docker_cache"])
                    self.assertEqual(plan["docker_targets"], [])

    def test_unowned_paths_keep_full_tests_with_other_inputs(self):
        change = ("M", "internal/platform/outbox/publication.go")
        empty = pr_gate.classify_changes([])
        self.assertEqual(empty["checks"], ["secrets", "go"])
        self.assertTrue(empty["go_full_tests"])
        for other in (("D", "unknown.conf"), ("M", "go.sum")):
            entries = [change, ("M", ".github/workflows/ci.yml"), other, change]
            plan = pr_gate.classify_changes(entries)
            self.assertEqual(plan, pr_gate.classify_changes(entries[::-1]))
            checks = ["secrets", "workflows", "go"]
            if other[1] == "go.sum":
                checks.append("process_contracts")
            self.assertEqual(plan["checks"], checks)
            self.assertTrue(plan["go_full_tests"])
            self.assertEqual(plan["changed_go"], [change])
            self.assertIn("actionlint", plan["mise_tools"])
            self.assertEqual("osv-scanner" in plan["mise_tools"], other[1] == "go.sum")

    def test_mixed_contracts_images_and_migrations_keep_their_scope(self):
        entries = [
            ("M", "tests/compatibility/test_checks.py"),
            ("A", "services/notes/migrations/00002_edits.sql"),
            ("M", "services/rates/etc/rates.yaml"),
            ("M", "services/standalone/etc/standalone.yaml"),
        ]
        plan = pr_gate.classify_changes(entries)
        self.assertEqual(plan["checks"], ["secrets", "python_checks", "contracts", "migrations", "docker"])
        self.assertTrue(plan["compatibility_tests"])
        self.assertEqual(plan["docker_targets"], ["rates/rates", "standalone/standalone"])
        self.assertTrue(plan["needs_go_cache"] and plan["needs_tools_cache"] and plan["needs_docker_cache"])
        self.assertIn("buf", plan["mise_tools"])
        shared = pr_gate.classify_changes([("M", "build/Dockerfile"), *entries])
        self.assertIn("*", shared["docker_targets"])

    def test_markdown_retains_other_owners_and_their_tools(self):
        workflow = pr_gate.classify_changes([("M", ".github/workflows/README.md")])
        self.assertEqual(workflow["checks"], ["secrets", "docs", "workflows"])
        verification = pr_gate.classify_changes([("A", "tests/verification/README.md")])
        self.assertEqual(verification["checks"], ["secrets", "docs", "python_checks"])
        self.assertIn("go", verification["mise_tools"].split())
        self.assertTrue(verification["needs_go_cache"])

    def test_ordinary_markdown_paths_select_docs_only(self):
        for path in (
            "README.md",
            "docs/roadmap.md",
            "docs/architecture/messaging/README.md",
            "docs/architecture/messaging/delivery.md",
            "internal/platform/event/README.md",
            "api/README.md",
        ):
            with self.subTest(path=path):
                plan = pr_gate.classify_changes([("M", path)])
                self.assertEqual(plan["checks"], ["secrets", "docs"])
                self.assertFalse(plan["needs_go_cache"])
                self.assertFalse(plan["needs_tools_cache"])
                self.assertFalse(plan["needs_docker_cache"])
                self.assertEqual(plan["mise_tools"], "--locked gitleaks jq lychee")

    def test_mixed_edits_and_deletions_stay_composable(self):
        plan = pr_gate.classify_changes(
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
            [("A", "services/orders/internal/logic/create_test.go")],
        )
        self.assertEqual(plan["checks"], ["secrets", "go", "process_contracts"])
        self.assertFalse(plan["go_full_tests"])
        self.assertTrue(plan["needs_go_cache"])
        self.assertFalse(plan["needs_tools_cache"])

    def test_platform_edit_runs_go_without_docker_or_contracts(self):
        plan = pr_gate.classify_changes(
            [("M", "internal/platform/outbox/publication.go")],
        )
        self.assertEqual(plan["checks"], ["secrets", "go"])
        self.assertFalse(plan["flags"]["process_contracts"])
        self.assertFalse(plan["flags"]["docker"])

    def test_transport_platform_edit_includes_process_contracts(self):
        plan = pr_gate.classify_changes(
            [("M", "internal/platform/web/server.go")],
        )
        self.assertEqual(plan["checks"], ["secrets", "go", "process_contracts"])

    def test_booking_database_checks_follow_the_example_and_runtime(self):
        for path in ("tests/adoption/testdata/booking/schema.sql",
                     "tests/adoption/testdata/booking/internal/handler/reservations.go",
                     "internal/platform/identity/browser/routes.go",
                     "internal/platform/web/server.go", "internal/platform/postgres/transaction.go",
                     "tests/fixtures/pgtest/cluster.go", "go.mod"):
            with self.subTest(path=path):
                plan = pr_gate.classify_changes([("M", "README.md"), ("M", path)])
                self.assertIn("go", plan["checks"])
                self.assertTrue(plan["booking"])
                self.assertTrue(main_guard.classify_deep([path])["run_messaging"])
        for path in ("tests/adoption/testdata/booking/README.md", "services/quotes/internal/logic/quotelogic.go"):
            self.assertFalse(pr_gate.classify_changes([("M", path)])["booking"])

    def test_client_fixture_selects_process_contracts_on_its_own(self):
        prefix = "tests/adoption/testdata/messaging/clients/services/calculations/"
        for path, checks in (("cmd/calculations/main.go", ["go", "process_contracts"]),
                             ("etc/calculations.yaml", ["process_contracts"]),
                             ("README.md", ["docs"])):
            with self.subTest(path=path):
                plan = pr_gate.classify_changes([("M", prefix + path)])
                self.assertEqual(plan["checks"], ["secrets", *checks])

    def test_contract_and_migration_selection(self):
        proto_plan = pr_gate.classify_changes(
            [("M", "api/proto/rates/v1/rates.proto")],
        )
        self.assertEqual(proto_plan["checks"], ["secrets", "contracts", "process_contracts"])
        self.assertTrue(proto_plan["needs_tools_cache"])
        self.assertIn("buf", proto_plan["mise_tools"])

        sql_plan = pr_gate.classify_changes(
            [("A", "services/orders/migrations/00001_init.sql")],
        )
        self.assertEqual(sql_plan["checks"], ["secrets", "migrations"])
        self.assertTrue(sql_plan["needs_tools_cache"])

    def test_docker_selection_targets_service_or_all(self):
        cfg_plan = pr_gate.classify_changes(
            [("M", "services/rates/etc/rates.yaml")],
        )
        self.assertEqual(cfg_plan["checks"], ["secrets", "docker"])
        self.assertEqual(cfg_plan["docker_targets"], ["rates/rates"])
        self.assertTrue(cfg_plan["needs_docker_cache"])

        df_plan = pr_gate.classify_changes(
            [("M", "build/Dockerfile")],
        )
        self.assertEqual(df_plan["checks"], ["secrets", "docker"])
        self.assertEqual(df_plan["docker_targets"], ["*"])

    def test_removed_image_target_preserves_fallback_alongside_known_target(self):
        inventory = json.loads(subprocess.check_output(
            ["go", "run", "./dev/repo", "list", "--json"], cwd=ROOT))
        targets = {target["id"]: target for target in inventory["targets"]}
        rates = ("M", "services/rates/etc/rates.yaml")
        selected = pr_gate.select_runtime_images(targets, ["rates/rates"])
        self.assertTrue({"rates/rates", "quotes/quotes"} <= selected)
        self.assertNotIn("standalone/standalone", selected)
        for change in (("D", "services/old/etc/old.yaml"), ("M", "build/Dockerfile")):
            plan = pr_gate.classify_changes([change, rates])
            self.assertEqual(pr_gate.select_runtime_images(targets, plan["docker_targets"]), set(targets))

    def test_either_provider_selects_the_consumer_and_the_other_provider(self):
        targets = {
            "quotes/quotes": dict(peers=["catalog/catalog", "rates/rates"]),
            "catalog/catalog": dict(),
            "rates/rates": dict(),
            "standalone/standalone": dict(),
        }
        group = {"catalog/catalog", "quotes/quotes", "rates/rates"}
        for owner in ("catalog", "rates", "quotes", "standalone"):
            with self.subTest(owner=owner):
                plan = pr_gate.classify_changes([("M", f"services/{owner}/etc/{owner}.yaml")])
                selected = pr_gate.select_runtime_images(targets, plan["docker_targets"])
                self.assertEqual(selected, {"standalone/standalone"} if owner == "standalone" else group)

    def test_shared_database_selection_includes_roles_and_peers(self):
        targets = {
            "orders/orders": dict(postgres=True, peers=["catalog/catalog"]),
            "orders/relay": dict(postgres=True),
            "orders/pulse": dict(),
            "catalog/catalog": dict(),
            "audit/audit": dict(postgres=True),
        }
        group = {"orders/orders", "orders/relay", "catalog/catalog"}
        for selected in group:
            with self.subTest(selected=selected):
                self.assertEqual(pr_gate.select_runtime_images(targets, [selected]), group)
        self.assertEqual(pr_gate.select_runtime_images(targets, ["orders/pulse"]), {"orders/pulse"})

    def test_binding_inputs_require_fresh_outputs(self):
        for path in (
            "dev/bindings.py", "dev/tools.sh", "tests/compatibility/test_bindings.py",
            "buf.gen.yaml", "buf.yaml", "internal/gen/ratesv1/rates.pb.go",
            "tests/adoption/testdata/messaging/api/events/orders/v1/order.proto",
            "tests/adoption/testdata/messaging/internal/gen/ordersv1/order.pb.go",
            "tests/adoption/invitations/testdata/events/api/events/invitations/events/v1/invitation_created.proto",
            "tests/adoption/invitations/testdata/events/internal/gen/events/invitations/v1/invitation_created.pb.go",
            "tests/adoption/invitations.api",
            "tests/adoption/invitations/internal/handler/routes.go",
            "tests/adoption/invitations/internal/types/types.go",
            "services/standalone/internal/handler/routes.go",
            "services/quotes/internal/types/types.go", "services/rates/internal/server/ratesserver.go",
        ):
            with self.subTest(path=path):
                plan = pr_gate.classify_changes([("M", path)])
                self.assertIn("contracts", plan["checks"])
                self.assertTrue(plan["needs_tools_cache"])

    def test_golangci_edit_enables_lint_all(self):
        plan = pr_gate.classify_changes([("M", ".golangci.yml")])
        self.assertTrue(plan["lint_all"])
        self.assertTrue(plan["go_full_tests"])


class GoScopeResolution(unittest.TestCase):
    def test_fixture_lint_uses_command_packages_and_declared_smoke_tags(self):
        smoke = "tests/adoption/testdata/messaging/services/audit/smoke/audit-reconcile/smoke_test.go"
        notes = "tests/adoption/testdata/notes/services/notes"
        notes_smoke = notes + "/smoke/notes/smoke_test.go"
        changes = [
            ("M", notes + "/cmd/notes/rename.go"),
            ("M", notes + "/cmd/notes/servicecontext_test.go"),
            ("M", notes_smoke),
            ("M", "tests/adoption/testdata/messaging/services/audit/internal/consumer/audit.go"),
            ("M", smoke),
            ("M", "internal/platform/postgres/pool.go"),
        ]
        with chdir(ROOT):
            scope = pr_gate.resolve_go_scope(changes, go_full_tests=False)
        self.assertEqual(scope["plain_lint_pkgs"], ["./internal/platform/postgres"])
        self.assertEqual(scope["smoke_files"], [smoke, notes_smoke])
        self.assertEqual(scope["tagged_lint_pkgs"], {
            "data": ["./" + notes + "/cmd/notes"],
            "messaging": ["./tests/adoption/testdata/messaging/services/audit/internal/consumer"],
            "smoke": ["./" + str(Path(smoke).parent), "./" + str(Path(notes_smoke).parent)],
        })

    def test_module_change_keeps_full_tests_and_both_lint_scopes(self):
        plan = pr_gate.classify_changes([
            ("M", "go.sum"),
            ("M", "tests/contract/peer_test.go"),
            ("M", "services/standalone/internal/logic/doublelogic.go"),
        ])
        with chdir(ROOT):
            scope = pr_gate.resolve_go_scope(plan["changed_go"], plan["go_full_tests"])
        self.assertEqual(scope["test_pkgs"], [
            "./...",
            "./tests/adoption/invitations/testdata/cmd/api/...",
            "./tests/adoption/invitations/testdata/jobs/...",
            "./tests/adoption/invitations/testdata/events/...",
        ])
        self.assertEqual(scope["plain_lint_pkgs"], ["./services/standalone/internal/logic"])
        self.assertEqual(scope["tagged_lint_pkgs"]["foundation"], ["./tests/contract"])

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
            self.assertEqual(verify.required_tests(scope["module_path"], scope["test_pkgs"]),
                             {(scope["module_path"] + "/services/standalone/internal/handler", "TestHTTPOperation")})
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

    def test_auth_and_keycloak_tags_route_to_tagged_lint(self):
        with chdir(ROOT):
            scope = pr_gate.resolve_go_scope(
                [
                    ("M", "tests/authentication/login_test.go"),
                    ("M", "tests/authentication/keycloak/rotation_test.go"),
                ],
                go_full_tests=False,
            )
        self.assertEqual(scope["tagged_lint_pkgs"].get("auth"), ["./tests/authentication"])
        self.assertEqual(scope["tagged_lint_pkgs"].get("keycloak"), ["./tests/authentication/keycloak"])
        self.assertEqual(scope["plain_lint_pkgs"], [])

    def test_invitations_testdata_packages_are_selected_for_lint_and_tests(self):
        with chdir(ROOT):
            cmd_scope = pr_gate.resolve_go_scope(
                [("M", "tests/adoption/invitations/testdata/cmd/api/main.go")],
                go_full_tests=False,
            )
            self.assertEqual(cmd_scope["plain_lint_pkgs"], ["./tests/adoption/invitations/testdata/cmd/api"])
            self.assertEqual(cmd_scope["tagged_lint_pkgs"], {})
            self.assertEqual(cmd_scope["test_pkgs"], ["./tests/adoption/invitations/testdata/cmd/api"])

            jobs_scope = pr_gate.resolve_go_scope(
                [("M", "tests/adoption/invitations/testdata/jobs/enqueue.go")],
                go_full_tests=False,
            )
            self.assertEqual(jobs_scope["plain_lint_pkgs"], ["./tests/adoption/invitations/testdata/jobs"])
            self.assertEqual(
                jobs_scope["tagged_lint_pkgs"].get("messaging"),
                [
                    "./tests/adoption/invitations/testdata/jobs",
                    "./tests/adoption/invitations/testdata/jobs/worker",
                ],
            )
            self.assertEqual(
                jobs_scope["test_pkgs"],
                [
                    "./tests/adoption/invitations/testdata/jobs",
                    "./tests/adoption/invitations/testdata/jobs/worker",
                ],
            )

            events_scope = pr_gate.resolve_go_scope(
                [("M", "tests/adoption/invitations/testdata/events/audit/audit.go")],
                go_full_tests=False,
            )
            self.assertEqual(events_scope["plain_lint_pkgs"], ["./tests/adoption/invitations/testdata/events/audit"])
            self.assertEqual(
                events_scope["tagged_lint_pkgs"].get("messaging"),
                [
                    "./tests/adoption/invitations/testdata/events",
                    "./tests/adoption/invitations/testdata/events/audit",
                ],
            )
            self.assertEqual(events_scope["test_pkgs"], ["./tests/adoption/invitations/testdata/events/audit"])

            app_scope = pr_gate.resolve_go_scope(
                [("M", "tests/adoption/invitations/internal/app/server.go")],
                go_full_tests=False,
            )
            self.assertIn("./tests/adoption/invitations/testdata/cmd/api", app_scope["test_pkgs"])

            tagged_scope = pr_gate.resolve_go_scope(
                [
                    ("M", "tests/adoption/invitations/testdata/jobs/worker/recovery_test.go"),
                    ("M", "tests/adoption/invitations/testdata/events/delivery_test.go"),
                ],
                go_full_tests=False,
            )
            self.assertEqual(tagged_scope["plain_lint_pkgs"], [])
            self.assertEqual(
                tagged_scope["tagged_lint_pkgs"].get("messaging"),
                [
                    "./tests/adoption/invitations/testdata/events",
                    "./tests/adoption/invitations/testdata/jobs/worker",
                ],
            )


class GoResults(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (self.root / "go.mod").write_text("module example.org/unit\n\ngo 1.27.5\n")
        (self.root / "logic.go").write_text("package unit\n")
        self.handler = "services/billing/internal/handler"
        folder = self.root / self.handler
        folder.mkdir(parents=True)
        policy = self.root / "dev/policy/service-tests.json"
        policy.parent.mkdir(parents=True)
        policy.write_text(json.dumps({self.handler + "/handler.go": ["TestHTTPOperation"]}))
        (folder / "handler.go").write_text("package handler\n")
        self.tests = folder / "operation_test.go"
        self.other = 'package handler\nimport "testing"\nfunc TestOther(t *testing.T) {}\n'

    def suite(self, packages, reject=None, replay=None, code=0):
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))
        env = os.environ | dict(REPO_SCRATCH=str(scratch), GOWORK="off")
        if replay is not None:
            (self.root / "stream").write_text(replay)
            go = self.root / "go"
            go.write_text(f"#!/bin/sh\ncat stream\nexit {code}\n")
            go.chmod(0o755)
            env["PATH"] = str(self.root) + os.pathsep + env["PATH"]
        result = subprocess.run([
            sys.executable, "-IB", "-c",
            f"import sys, json; sys.path.insert(0, {str(ROOT / 'dev')!r}); import verify; "
            "packages = sys.argv[1:]; "
            "expected = verify.required_tests('example.org/unit', packages); "
            "print(json.dumps(verify.suite('race', packages, expected)))",
            *packages,
        ], cwd=self.root, env=env, text=True, capture_output=True)
        if reject:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(reject, result.stderr)
            return
        self.assertEqual(result.returncode, 0, result.stderr)
        cases, meta = json.loads(result.stdout.splitlines()[-1])
        self.assertIn(f"named passes={len(cases)}", result.stdout)
        return cases, meta, (scratch / "race.jsonl").read_text()

    def test_scoped_packages_and_required_operation(self):
        cases, meta, _ = self.suite(["."])
        self.assertEqual(cases, [])
        self.assertEqual(meta["packages"], [])
        self.assertEqual(meta["without_tests"], ["example.org/unit"])
        self.suite(["./" + self.handler], "Missing required race tests")
        self.tests.write_text(self.other)
        self.suite(["./..."], "TestHTTPOperation")
        self.tests.write_text(self.other + "func TestHTTPOperation(t *testing.T) { t.SkipNow() }\n")
        self.suite(["./..."], "Unexpected skip")
        self.tests.write_text(self.other + "func TestHTTPOperation(t *testing.T) { t.FailNow() }\n")
        self.suite(["./..."], "race failed")
        self.tests.write_text(self.other + "func TestHTTPOperation(t *testing.T) {}\n")
        cases, meta, _ = self.suite([".", "./" + self.handler])
        self.assertEqual({case["name"] for case in cases}, {"TestOther", "TestHTTPOperation"})
        self.assertEqual(meta["packages"], ["example.org/unit/" + self.handler])
        self.assertEqual(meta["without_tests"], ["example.org/unit"])

    def test_handler_test_addition_and_deletion_select_the_case(self):
        cwd = os.getcwd()
        self.addCleanup(os.chdir, cwd)
        os.chdir(self.root)
        self.tests.write_text(self.other)
        for status in ("A", "D"):
            with self.subTest(status=status):
                if status == "D":
                    self.tests.unlink()
                plan = pr_gate.classify_changes([(status, str(self.tests.relative_to(self.root)))])
                scope = pr_gate.resolve_go_scope(plan["changed_go"], plan["go_full_tests"])
                self.assertEqual(scope["test_pkgs"], ["./" + self.handler] if status == "A" else ["./..."])
                self.suite(scope["test_pkgs"], "TestHTTPOperation")

    def test_deleted_one_shot_case_cannot_pass_on_unrelated_results(self):
        package = "dev/internal/profile"
        fixture = self.root / package
        fixture.mkdir(parents=True)
        for name in ("profile.go", "profile_test.go"):
            (fixture / name).write_bytes((ROOT / package / name).read_bytes())
        (fixture / "other_test.go").write_text(
            'package profile\nimport "testing"\nfunc TestOther(t *testing.T) {}\n')
        selected = ["./" + package]
        tests = fixture / "profile_test.go"
        original = tests.read_bytes()
        tests.unlink()
        self.suite(selected, "TestOneShotWorkerCase")
        self.suite(["./..."], "TestOneShotWorkerCase")
        tests.write_bytes(original)
        cases, _, _ = self.suite(selected)
        self.assertIn("TestOneShotWorkerCase", {case["name"] for case in cases})

    def test_duplicate_or_unfinished_named_test(self):
        self.tests.write_text(self.other + "func TestHTTPOperation(t *testing.T) {}\n")
        selected = ["./" + self.handler]
        _, _, stream = self.suite(selected)
        passed = next(line for line in stream.splitlines(keepends=True)
                      if json.loads(line).get("Test") == "TestOther" and json.loads(line)["Action"] == "pass")
        self.suite(selected, "Unexpected result", stream.replace(passed, passed * 2))
        self.suite(selected, "Missing terminal results", stream.replace(passed, ""))

    def test_reject_incomplete_duplicate_and_unsuccessful_streams(self):
        _, _, stream = self.suite(["."])
        self.suite(["."], "Missing terminal results", "")
        self.suite(["."], "Missing terminal results", "".join(stream.splitlines(keepends=True)[:-1]))
        self.suite(["."], "Truncated test output", stream.rstrip())
        self.suite(["."], "Duplicate or missing package", stream + stream)
        self.suite(["."], "non-zero exit status 1", stream, code=1)


class MessagingShardsAndFailureOutput(unittest.TestCase):
    def test_messaging_shards_partition_inventory_exactly(self):
        with chdir(ROOT):
            full = verify.messaging_tests()
            core = verify.messaging_tests("core")
            integration = verify.messaging_tests("integration")
            self.assertEqual(set(core) & set(integration), set())
            self.assertEqual(set(core) | set(integration), set(full))
            self.assertEqual({line.split()[0] for line in integration}, {"tests/adoption", "tests/integration"})
            module = verify.output("go", "list", "-m")
            packages = verify.output(
                "go", "list", "-mod=readonly", "-tags=messaging", "-f",
                "{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}",
                "./tests/...", "./tests/adoption/testdata/messaging/...", "./tests/adoption/testdata/notes/...",
                "./tests/adoption/testdata/booking/...", "./tests/adoption/invitations/testdata/cmd/...",
                "./tests/adoption/invitations/testdata/jobs/...", "./tests/adoption/invitations/testdata/events/...",
            )
            tested = {line.split()[0] for line in full if line.startswith("tests/")}
            self.assertEqual({pkg.removeprefix(module + "/") for pkg in packages.split()}, tested)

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
    def test_renaming_store_input_to_markdown_keeps_data_coverage(self):
        with tempfile.TemporaryDirectory() as work, chdir(work):
            env = os.environ | dict(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")

            def git(*args):
                subprocess.run(["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid", *args],
                               env=env, check=True)

            git("init", "-q", "-b", "main")
            Path("deploy").mkdir()
            source = Path("deploy/postgres.sql")
            source.write_text("SELECT 1;\n")
            git("add", str(source))
            git("commit", "-qm", "base")
            git("mv", str(source), "README.md")
            before = pr_gate.diff_entries("HEAD", "HEAD", allow_dirty=True)
            git("commit", "-qm", "move")
            after = pr_gate.diff_entries("HEAD^", "HEAD")
            self.assertEqual(before, after)
            self.assertTrue(pr_gate.classify_changes(after)["go_full_tests"])
            files = main_guard.changed_files("HEAD^", "HEAD")
            self.assertTrue(main_guard.classify_deep(files)["run_data"])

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

    def test_deep_plan_keeps_fixture_dependencies_with_readme(self):
        for path, data in (
            ("services/standalone/internal/logic/doublelogic.go", True),
            ("dev/evidence.py", True),
            ("internal/platform/local/config.go", True),
            ("internal/platform/identity/bearer.go", True),
            ("internal/platform/jobs/enqueue/client.go", True),
            ("internal/platform/event/event.go", True),
            ("internal/platform/outbox/routes.go", True),
            ("internal/platform/peer/client.go", False),
            ("internal/platform/testkit/mtls/cert.go", False),
        ):
            for files in ([path], ["README.md", path], [path, "README.md"]):
                with self.subTest(files=files):
                    self.assertEqual(main_guard.classify_deep(files),
                                     dict(run_data=data, run_messaging=True, run_images_security=True))

    def test_deep_plan_skips_unrelated_suites(self):
        docs_only = main_guard.classify_deep(["README.md", "docs/roadmap.md"])
        self.assertFalse(any(docs_only.values()))

        pg_only = main_guard.classify_deep(["internal/platform/postgres/pool.go"])
        self.assertTrue(pg_only["run_data"])
        self.assertTrue(pg_only["run_messaging"])
        self.assertTrue(pg_only["run_images_security"])

        for path in ("tests/adoption/invitations/verify.sql", "tests/adoption/invitations/testdata/cmd/api/main.go",
                     "tests/adoption/invitations.api", "dev/tools/go.mod", "dev/tools/go.sum",
                     "internal/platform/endpoint/endpoint.go", "internal/platform/idempotency/key.go",
                     "tests/adoption/testdata/messaging/Dockerfile"):
            self.assertTrue(main_guard.classify_deep([path])["run_data"], path)

        svc_only = main_guard.classify_deep(["services/quotes/internal/logic/quotelogic.go"])
        self.assertFalse(svc_only["run_data"])
        self.assertFalse(svc_only["run_messaging"])
        self.assertTrue(svc_only["run_images_security"])

        for path in ("tests/integration/messaging_images_test.go", "tests/integration/jetstream/jetstream_test.go",
                     "tests/adoption/worker_recovery_test.go", "tests/fixtures/pgtest/cluster.go"):
            self.assertTrue(main_guard.classify_deep([path])["run_messaging"], path)

    def test_deep_plan_selects_data_and_messaging_for_protected_notes(self):
        for path in (
            "tests/adoption/testdata/notes/cmd/protected/main.go",
            "tests/adoption/testdata/notes/cmd/protected/main_test.go",
            "tests/adoption/testdata/notes/services/notes/migrations/00001_notes.sql",
            "tests/adoption/testdata/notes/services/notes/verify.sql",
            "tests/integration/protected_test.go",
        ):
            for files in ([path], ["README.md", path], [path, "README.md"]):
                with self.subTest(files=files):
                    self.assertEqual(
                        main_guard.classify_deep(files),
                        dict(run_data=True, run_messaging=True, run_images_security=False),
                    )


if __name__ == "__main__":
    unittest.main()
