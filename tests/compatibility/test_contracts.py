"""Exercise the contract gate with real Git history and real Buf, without running base code."""
from contextlib import chdir
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


GATE = Path("dev/contracts.py").resolve()
PROTO = Path("api/proto/demo/v1/demo.proto")
SCHEMA = """syntax = "proto3";
package demo.v1;
message Record {
  optional int32 value = 1;
}
"""
HTTP = Path("api/http/web.api")
EVENT = Path("api/events/web/events/v1/recorded.proto")
EVENT_SCHEMA = SCHEMA.replace("demo.v1", "web.events.v1")


def write(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(data)


def git(*args):
    return subprocess.check_output(["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.org",
                                    "-c", "commit.gpgSign=false", "-c", "core.hooksPath=/dev/null", *args],
                                   text=True).strip()


class ContractHistory(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(chdir(directory))
        git("init", "--quiet")
        write("services/web/cmd/web/app.go", 'package main\nfunc main() { panic("never run") }\n')
        write(HTTP, 'syntax = "v1"\n')
        self.targets = [dict(id="web/web", kind="api", peers=[])]

    def commit(self):
        git("add", "services", "api")
        git("commit", "-qm", "fixture")
        return git("rev-parse", "HEAD")

    def check(self, base, failure=None, *, plan=None):
        with tempfile.TemporaryDirectory() as output:
            folder = Path(output)
            inputs = dict(tested=git("rev-parse", "HEAD"), tree=git("rev-parse", "HEAD^{tree}"),
                          base=base)
            write(folder / "inputs.json", json.dumps(inputs))
            if plan is None:
                plan = json.dumps(dict(schema=1, tools=["dev/repo"], targets=self.targets))
            write(folder / "plan.json", plan)
            result = subprocess.run([sys.executable, "-IB", GATE, folder], capture_output=True, text=True)
            receipt = folder / "compatibility.json"
            if failure:
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(failure, result.stdout + result.stderr)
                self.assertFalse(receipt.exists())
                return None
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
            return json.loads(receipt.read_bytes())

    def test_migrations_require_the_tool_even_after_removal(self):
        first = self.commit()
        self.assertEqual(self.check(None)["migrations"]["status"], "not_applicable")
        migration = Path("services/web/migrations/00001_initial.sql")
        write(migration, "-- +goose Up\nSELECT 1;\n")
        second = self.commit()
        self.check(first, "Restore migration history and its tool")
        migration.unlink()
        self.commit()
        self.check(second, "Restore migration history and its tool")

    def test_service_migrations_are_immutable(self):
        migration = Path("services/web/migrations/00001_initial.sql")
        fixture = Path("tests/adoption/testdata/shop/services/web/migrations/00001_initial.sql")
        for path in (migration, fixture):
            write(path, "-- +goose Up\nSELECT 1;\n")
        git("add", "tests")
        base = self.commit()
        for path in (migration, fixture):
            write(path, "-- +goose Up\nSELECT 2;\n")
        git("add", "tests")
        self.commit()
        result = subprocess.run([sys.executable, "-IB", GATE.with_name("migrations.py"), "check", base],
                                capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stderr.strip(), "services/web: applied migration inputs changed")

    def test_product_migration_package(self):
        for path in (".gitignore", "go.mod", "go.sum", "dev/migrations.py", "dev/internal/profile/profile.go",
                     "dev/migrate/main.go", "dev/migrate/history.go", "dev/migrate/manifest.go",
                     "internal/platform/postgres/pool.go", "internal/platform/endpoint/endpoint.go"):
            write(path, (GATE.parents[1] / path).read_text())
        git("add", ".gitignore", "go.mod", "go.sum", "dev", "internal")
        image = "sha256:" + "a" * 64
        bundle = Path(self.enterContext(tempfile.TemporaryDirectory())) / "bundle"

        def package(roles, commit):
            return subprocess.run([sys.executable, "-IB", "dev/migrations.py", "package-product",
                                   "web/web", roles, commit, image, bundle], capture_output=True, text=True)

        def reject(roles, commit, reason):
            result = package(roles, commit)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(reason, result.stderr)
            self.assertFalse(bundle.exists())

        base = self.commit()
        reject("app", base, "services/web: missing committed migrations")
        write("services/web/migrations/00001_initial.sql", "-- +goose Up\nSELECT 1;\n")
        reject("app", self.commit(), "Expected one committed verification SELECT")
        write("services/web/verify.sql", "SELECT true;\n")
        revision = self.commit()
        reject("app", base, "Release revision differs from HEAD")
        reject("worker", revision, "Database logins disagree with owner commands")

        result = package("app", revision)
        self.assertEqual(result.returncode, 0, result.stderr)
        raw = (bundle / "manifest.json").read_bytes()
        self.assertEqual(result.stdout.strip(), "sha256:" + hashlib.sha256(raw).hexdigest())
        manifest = json.loads(raw)
        self.assertEqual(manifest["target"], "web/web")
        self.assertEqual(manifest["roles"], ["app"])
        self.assertEqual(manifest["revision"], revision)
        self.assertEqual(manifest["image"], image)
        self.assertNotIn("river", manifest)
        binary = bundle / "migrate"
        self.assertEqual(manifest["binary"], "sha256:" + hashlib.sha256(binary.read_bytes()).hexdigest())
        build = json.loads(subprocess.check_output(["go", "version", "-m", "-json", binary]))
        deps = {dep["Path"] for dep in build["Deps"]}
        self.assertIn("github.com/pressly/goose/v3", deps)
        self.assertFalse(any(path.startswith("github.com/riverqueue/") for path in deps))

    def test_retained_examples(self):
        first = self.commit()
        self.assertEqual(self.check(None)["jobs"]["status"], "not_applicable")
        task = Path("tests/compatibility/jobs/web_task_v1.json")
        wire = Path("tests/compatibility/events/web_created_v1.json")
        write(task, '{"operation":"reconcile"}')
        write(wire, json.dumps(dict(current=dict(Subject="web.created.v1", Data="CAE=",
              Header={"ce-type": ["web.created.v1"], "ce-dataschema": ["urn:web:created:v1"]}))))
        git("add", "tests")
        second = self.commit()
        report = self.check(first)
        self.assertEqual(report["jobs"]["status"], "new_baseline")
        self.assertEqual(report["events"]["fixtures"][wire.stem]["subject"], "web.created.v1")
        write(task, '{"operation":"delete"}')
        git("add", "tests")
        self.commit()
        self.check(second, "retained history removed or rewritten")
        write(task, '{"operation":"reconcile"}')
        wire.unlink()
        git("add", "tests")
        self.commit()
        self.check(second, "retained history removed or rewritten")

    def test_proto_lifecycle(self):
        first = self.commit()
        self.assertEqual(self.check(None)["rpc"]["status"], "not_applicable")
        write(HTTP, 'syntax = "v1"\n\n')
        self.commit()
        self.assertEqual(self.check(first)["rpc"]["status"], "not_applicable")
        write(PROTO, SCHEMA)
        write("services/demo/cmd/demo/service.go", "package main\n")
        self.targets.append(dict(id="demo/demo", kind="rpc", peers=[]))
        second = self.commit()
        report = self.check(first)
        self.assertEqual(report["rpc"]["status"], "new_baseline")
        self.assertEqual(report["http"]["owner_review_required"], ["web.api"])
        self.check(None, "Only a root commit")
        extra = PROTO.with_name("unused.proto")
        write(extra, SCHEMA.replace("Record", "Unused"))
        self.commit()
        self.check(second, "Unregistered")
        extra.unlink()
        write(PROTO, SCHEMA.replace("  optional int32 value",
                                    "  // buf:lint:ignore FIELD_LOWER_SNAKE_CASE\n  optional int32 badName"))
        self.commit()
        self.check(second, "lower_snake_case")
        write(PROTO, SCHEMA.replace("value", "renamed"))
        write("buf.yaml", "version: v2\nbreaking:\n  use: [WIRE]\n")
        git("add", "buf.yaml")
        self.commit()
        self.check(second, "changed name")
        write(PROTO, SCHEMA.replace("}", "  optional string note = 2;\n}"))
        self.commit()
        self.assertEqual(self.check(second)["rpc"]["status"], "pass")
        PROTO.unlink()
        self.commit()
        self.check(second, "last Protobuf")

    def test_commands_and_http(self):
        worker = Path("services/web/cmd/worker/jobs.go")
        write(worker, "package main\n")
        first = self.commit()
        worker.unlink()
        write(HTTP, 'syntax = "v1"\n\n')
        second = self.commit()
        report = self.check(first)
        self.assertEqual(report["removed"], ["web/worker"])
        self.assertEqual(report["http"]["owner_review_required"], ["web.api"])
        self.assertEqual(report["http"]["changed_blobs"]["web.api"], {
            "base": git("rev-parse", f"{first}:{HTTP}"), "tested": git("rev-parse", f"{second}:{HTTP}")})
        self.check(second, "distinct baseline")
        unrelated = git("commit-tree", "HEAD^{tree}", "-m", "unrelated history")
        self.check(unrelated, "ancestor")
        self.check("f" * 40, "cat-file")
        self.targets[0]["peers"] = ["missing/missing"]
        self.check(first, "missing RPC provider")
        self.targets[0]["peers"] = []
        HTTP.unlink()
        self.commit()
        self.check(second, "HTTP contract removal")

    def test_api_peers_are_sorted_unique_rpc_commands(self):
        for owner in ("catalog", "rates"):
            write(f"services/{owner}/cmd/{owner}/main.go", "package main\n")
            write(f"api/proto/{owner}/v1/{owner}.proto", SCHEMA.replace("demo.v1", owner + ".v1"))
            self.targets.append(dict(id=f"{owner}/{owner}", kind="rpc", peers=[]))
        self.commit()
        api, catalog, rates = self.targets
        peers = [catalog["id"], rates["id"]]
        for selected in (peers[:1], peers):
            api["peers"] = selected
            self.assertEqual(self.check(None)["rpc"]["status"], "new_baseline")
        for invalid in (peers[::-1], peers[:1] * 2, [api["id"]], None, {}):
            with self.subTest(peers=invalid):
                api["peers"] = invalid
                self.check(None, "invalid peers")
        api["peers"] = peers
        rates["peers"] = [catalog["id"]]
        self.check(None, "invalid peers")
        rates["peers"] = []
        self.targets.append(catalog)
        self.check(None, "Plan and committed commands differ")

    def test_duplicate_peer_list_does_not_hide_a_dependency(self):
        self.commit()
        plan = '''{"schema":1,"tools":["dev/repo"],"targets":[
            {"id":"web/web","kind":"api","peers":["missing/missing"],"peers":[]}
        ]}'''
        self.check(None, "duplicate JSON key", plan=plan)

    def test_messaging_proto_history(self):
        fixture = Path("tests/adoption/testdata/messaging")
        write(fixture / PROTO, SCHEMA)
        write(fixture / EVENT, EVENT_SCHEMA)
        git("add", "tests")
        first = self.commit()
        self.assertEqual(self.check(None)["messaging"]["events"]["status"], "new_baseline")
        for path, schema in ((PROTO, SCHEMA), (EVENT, EVENT_SCHEMA)):
            write(fixture / path, schema.replace("value", "renamed"))
            git("add", "tests")
            self.commit()
            self.check(first, "changed name")
            write(fixture / path, schema)

    def test_invitation_event_history(self):
        source = Path("tests/adoption/invitations/testdata/events") / EVENT
        write(source, EVENT_SCHEMA)
        git("add", "tests")
        first = self.commit()
        self.assertEqual(self.check(None)["invitations"]["status"], "new_baseline")
        write(source, EVENT_SCHEMA.replace("value", "renamed"))
        git("add", "tests")
        self.commit()
        self.check(first, "changed name")

    def test_event_history(self):
        first = self.commit()
        self.assertEqual(self.check(None)["events"]["status"], "not_applicable")
        write(EVENT, EVENT_SCHEMA)
        second = self.commit()
        self.assertEqual(self.check(first)["events"]["status"], "new_baseline")
        write(EVENT, EVENT_SCHEMA.replace("}", "  optional string note = 2;\n}"))
        third = self.commit()
        write(EVENT, EVENT_SCHEMA)
        report = self.check(second)
        self.assertEqual(report["events"]["status"], "pass")
        self.assertNotEqual(report["events"]["base"], report["events"]["tested"])
        self.assertEqual(report["events"]["owner_review_required"], [str(EVENT)])
        self.assertEqual(report["rpc"]["status"], "not_applicable")
        self.assertEqual(report["http"]["status"], "unchanged")
        write(EVENT, EVENT_SCHEMA.replace("value", "renamed"))
        self.commit()
        self.check(second, "changed name")
        EVENT.unlink()
        self.commit()
        self.check(third, "last Protobuf")

    def test_event_owner(self):
        first = self.commit()
        orphan = Path("api/events/absent/events/v1/recorded.proto")
        write(orphan, EVENT_SCHEMA.replace("web.events", "absent.events"))
        second = self.commit()
        self.check(first, "absent")
        orphan.unlink()
        self.commit()
        self.check(second, "absent")

    def test_event_removal_with_sibling(self):
        write(EVENT, EVENT_SCHEMA)
        write(EVENT.with_name("archived.proto"), EVENT_SCHEMA.replace("Record", "Archived"))
        first = self.commit()
        self.assertEqual(self.check(None)["events"]["status"], "new_baseline")
        EVENT.unlink()
        self.commit()
        self.check(first, "recorded.proto")


if __name__ == "__main__":
    unittest.main()
