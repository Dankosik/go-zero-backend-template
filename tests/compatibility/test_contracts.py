"""Exercise the product gate with real Git history and real Buf, without running base code."""
from contextlib import chdir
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
        write("services/web/service.profile", '{"name":"web","kind":"api"}')
        write(HTTP, 'syntax = "v1"\n')
        self.targets = [dict(id="web/web", kind="api", peers=[])]

    def commit(self):
        git("add", "services", "api")
        git("commit", "-qm", "fixture")
        return git("rev-parse", "HEAD")

    def check(self, base, failure=None):
        with tempfile.TemporaryDirectory() as output:
            folder = Path(output)
            inputs = dict(tested=git("rev-parse", "HEAD"), tree=git("rev-parse", "HEAD^{tree}"),
                          base=base, mode="product")
            write(folder / "inputs.json", json.dumps(inputs))
            write(folder / "plan.json", json.dumps(dict(schema=1, tools=["dev/generator", "dev/repo"],
                                                        targets=self.targets)))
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

    def test_proto_lifecycle(self):
        first = self.commit()
        self.assertEqual(self.check(None)["rpc"]["status"], "not_applicable")
        write(HTTP, 'syntax = "v1"\n\n')
        self.commit()
        self.assertEqual(self.check(first)["rpc"]["status"], "not_applicable")
        write(PROTO, SCHEMA)
        write("services/demo/cmd/demo/service.go", "package main\n")
        write("services/demo/service.profile", '{"name":"demo","kind":"rpc"}')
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
        self.check(first, "RPC peers differ")
        self.targets[0]["peers"] = []
        HTTP.unlink()
        self.commit()
        self.check(second, "HTTP contract removal")


if __name__ == "__main__":
    unittest.main()
