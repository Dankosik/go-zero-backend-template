from pathlib import Path
import json
import os
import subprocess
import tempfile
import unittest


class Profiles(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.repo = self.work / "checkout"
        self.env = os.environ | dict(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
                                     GIT_AUTHOR_NAME="Fixture", GIT_COMMITTER_NAME="Fixture",
                                     GIT_AUTHOR_EMAIL="checks@example.invalid", GIT_COMMITTER_EMAIL="checks@example.invalid")
        for key in ("CI_PROFILE", "GITHUB_STEP_SUMMARY", "REPO_SCRATCH"):
            self.env.pop(key, None)
        head = self.command("git", "rev-parse", "HEAD")
        self.command("git", "clone", "--quiet", "--no-checkout", "--no-hardlinks", ".", self.repo)
        self.command("git", "checkout", "-q", "--detach", head)

    def command(self, *args):
        return subprocess.check_output(args, cwd=self.repo if self.repo.exists() else None,
                                       env=self.env, text=True).strip()

    def check_profile(self, expected, old, label):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(dir=self.work)))
        self.env["REPO_SCRATCH"] = str(folder)
        self.command("python3", "-IB", "dev/verify.py", "inputs", folder, "change", old)
        profile = self.command("python3", "-IB", "dev/verify.py", "profile", folder)
        self.assertEqual(profile, expected, label)
        return folder

    def select(self, expected, *paths):
        old = self.command("git", "rev-parse", "HEAD")
        for name in paths:
            with (self.repo / name).open("a") as source:
                source.write("\n")
        if paths:
            self.command("git", "add", "--", *paths)
        self.command("git", "commit", "-qm", "Profile fixture", "--allow-empty")
        return self.check_profile(expected, old, paths)

    def commit_edit(self, expected, name, content):
        old = self.command("git", "rev-parse", "HEAD")
        target = self.repo / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)
        self.command("git", "add", "--", name)
        self.command("git", "commit", "-qm", "Profile fixture")
        return self.check_profile(expected, old, name)

    def test_selection(self):
        docs = "docs/roadmap.md"
        service = "services/quotes/internal/logic/quotelogic_test.go"
        api = "api/http/standalone.api"
        worker = "dev/templates/worker.go.tmpl"
        docker = "build/Dockerfile"
        self.select("full")
        self.select("docs", docs)
        self.select("full", "dev/templates/product.md")
        self.select("full", "README.md")
        self.select("service", service, docs)
        self.select("contracts", api)
        self.select("generation", worker)
        self.select("images", "deploy/compose.yaml")
        self.select("full", docker)
        self.select("full", "dev/generator/render.go")
        self.select("full", "dev/templates/api-smoke.go.tmpl")
        self.select("full", "dev/templates/durable-smoke.go.tmpl")
        self.select("full", "dev/templates/buf.events.yaml.tmpl")
        self.select("full", "dev/policy/messaging-tests.txt")
        for component in ("event", "idempotency", "jetstream", "jobs"):
            self.select("full", f"internal/platform/{component}/README.md")
        self.select("docs", "internal/platform/testkit/README.md")
        sql = "tests/adoption/testdata/notes/services/notes/migrations/00001_notes.sql"
        self.select("full", "tests/adoption/testdata/messaging/services/orders/migrations/00001_drafts.sql")
        self.select("data", sql)
        self.select("data", sql, docs)
        self.select("full", sql, "services/standalone/internal/logic/doublelogic.go")
        self.select("full", "tests/adoption/testdata/notes/services/notes/etc/notes.yaml.tmpl")
        self.select("full", "internal/platform/web/json.go")
        self.select("full", "internal/platform/postgres/pool.go")
        self.select("full", "dev/evidence.py")
        self.select("full", worker, docker)
        self.select("full", api, docker)
        self.select("full", "services/quotes/smoke/quotes/smoke_test.go", ".github/workflows/ci.yml")

    def test_data_and_topology_selection(self):
        cfg = "services/standalone/etc/standalone.yaml"
        profile = "services/standalone/service.profile"
        original_cfg = (self.repo / cfg).read_text()
        original_profile = (self.repo / profile).read_text()
        self.commit_edit("full", "api/events/demo/events/v1/saved.proto", 'syntax = "proto3";\n')
        for section in ("\nCache:\n  MaxConns: 2\n", "\nJetStream:\n  Name: worker\n"):
            self.commit_edit("full", cfg, original_cfg + section)
            self.commit_edit("full", cfg, original_cfg)
        self.commit_edit("full", profile, original_profile.replace("{", '{"features":["jobs"],', 1))
        self.commit_edit("full", profile, original_profile)

    def test_original_git_objects(self):
        self.env.pop("GIT_NO_REPLACE_OBJECTS", None)
        path = "services/quotes/internal/logic/quotelogic_test.go"
        folder = self.select("service", path)
        inputs = json.loads((folder / "inputs.json").read_bytes())
        self.env.pop("REPO_SCRATCH")
        blob = self.command("git", "rev-parse", "HEAD:" + path)
        smoke = self.command("git", "rev-parse", "HEAD:services/quotes/smoke/quotes/smoke_test.go")
        self.command("git", "replace", blob, smoke)
        with self.subTest(replacement="service source"):
            self.assertIn("//go:build smoke", self.command("git", "cat-file", "blob", blob))
            self.assertEqual(self.command("python3", "-IB", "dev/verify.py", "profile", folder), "service")
        self.command("git", "replace", "-d", blob)
        root = self.command("git", "commit-tree", "HEAD^{tree}", "-m", "Unrelated root")
        self.command("git", "replace", inputs["tested"], root)
        with self.subTest(replacement="parents"):
            second = Path(self.enterContext(tempfile.TemporaryDirectory(dir=self.work)))
            self.command("python3", "-IB", "dev/verify.py", "inputs", second, "change", inputs["base"])
            self.assertEqual(json.loads((second / "inputs.json").read_bytes()), inputs)

    def test_embedded_document(self):
        self.select("docs", "docs/roadmap.md")
        (self.repo / "guide.go").write_text(
            'package guide\n\nimport _ "embed"\n\n//go:embed docs/roadmap.md\nvar text string\n')
        self.command("git", "add", "--", "guide.go")
        self.command("git", "commit", "-qm", "Embed the guide")
        self.select("full", "docs/roadmap.md")

    def test_document_mode(self):
        path = "docs/roadmap.md"
        self.command("git", "config", "core.filemode", "true")
        (self.repo / path).chmod(0o755)
        self.command("git", "add", "--", path)
        self.assertIn("100644 => 100755", self.command("git", "diff", "--cached", "--summary"))
        self.select("full")

    def test_rpc_consumer(self):
        folder = self.select("images", "services/rates/etc/rates.yaml")
        plan = json.loads(self.command("go", "run", "./dev/repo", "list", "--json"))
        (folder / "plan.json").write_text(json.dumps(plan))
        self.command("python3", "-IB", "dev/verify.py", "scope", folder)
        selected = json.loads((folder / "images/plan.json").read_bytes())
        targets = {target["id"] for target in selected["targets"]}
        self.assertIn("quotes/quotes", targets)
        self.assertIn("rates/rates", targets)
        self.assertNotIn("standalone/standalone", targets)
        for target in plan["targets"]:
            if "rates/rates" in target["peers"]:
                self.assertIn(target["id"], targets)


if __name__ == "__main__":
    unittest.main()
