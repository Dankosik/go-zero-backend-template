"""Exercise the installed commands with only the selected tools on PATH."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


ROOT = Path.cwd()
FIXTURE = Path("tests/adoption/testdata/messaging")
ROUTES = Path("services/standalone/internal/handler/routes.go")
EVENT = FIXTURE / "internal/gen/events/orders/v1/order_drafted.pb.go"
RPC = {"goctl", "buf", "protoc", "protoc-gen-go", "protoc-gen-go-grpc"}
HOST = {"go", "gofmt", "just", "bash", "sh", "git", "cp", "find", "awk", "cksum", "mkdir", "mktemp", "mv", "rm"}
CHECK = ("python3", "-IB", "dev/bindings.py", "check")


class Bindings(unittest.TestCase):
    def setUp(self):
        temp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.root = temp / "repo"
        self.bin = temp / "bin"
        self.bin.mkdir()
        path = str(self.root / ".tools/bin") + os.pathsep + str(self.bin)
        self.env = dict(os.environ, HOME=str(temp), PATH=path, MISE_CEILING_PATHS=str(temp),
                        GOWORK="off", GOENV="off", GOTOOLCHAIN="local", GOFLAGS="")
        for key in ("GOCACHE", "GOMODCACHE", "GOPATH"):
            self.env[key] = subprocess.check_output(["go", "env", key], text=True).strip()
        (self.bin / "python3").symlink_to(sys.executable)
        self.enable(*HOST)
        self.copy("go.mod", "go.sum", "mise.toml", "justfile", "dev/postgres.just", "dev/messaging.just",
                  "dev/bindings.py", "dev/tools.sh", "dev/tools", "buf.yaml", "buf.gen.yaml", "buf.events.yaml")

    def enable(self, *tools):
        for name in tools:
            path = shutil.which(name, path=str(ROOT / ".tools/bin") + os.pathsep + os.environ["PATH"])
            self.assertIsNotNone(path, f"install {name} before the binding checks")
            (self.bin / name).symlink_to(path)

    def copy(self, *paths):
        for path in paths:
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            if Path(path).is_dir():
                shutil.copytree(path, target)
            else:
                shutil.copyfile(path, target)

    def tree(self):
        return {p.relative_to(self.root): p.read_bytes() for p in self.root.rglob("*")
                if p.is_file() and ".tools" not in p.parts}

    def command(self, *args, reject=None):
        if reject:
            before = self.tree()
        result = subprocess.run(args, cwd=self.root, env=self.env, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True)
        if reject:
            self.assertNotEqual(result.returncode, 0, args)
            self.assertIn(reject, result.stdout)
            self.assertEqual(self.tree(), before)
        else:
            self.assertEqual(result.returncode, 0, result.stdout)
            return result.stdout

    def edit(self, path, old, new):
        target = self.root / path
        data = target.read_text()
        self.assertEqual(data.count(old), 1)
        target.write_text(data.replace(old, new))

    def test_worker_without_generators(self):
        worker = self.root / "services/pulse/cmd/pulse"
        worker.mkdir(parents=True)
        (worker / "main.go").write_text('package main\nimport "time"\nfunc main(){for range time.Tick(time.Minute) {}}\n')
        self.command("just", "generate")
        self.command(*CHECK)
        self.command("go", "build", "./services/pulse/cmd/pulse")

    def test_setup_profiles(self):
        for profile in ("core", "image"):
            self.command("just", "--dry-run", "doctor", profile)
        for profile in ("install", "audit", "plugins", "release", "unknown", "notcore", "image-extra", ""):
            self.command("just", "--dry-run", "doctor", profile, reject="does not match pattern")

    def test_http_only(self):
        self.copy("api/http/standalone.api", "services/standalone")
        self.command("just", "generate", reject="require goctl:")
        self.command("just", "tools", "--api")
        self.assertEqual([p.name for p in (self.root / ".tools/bin").iterdir()], ["goctl"])
        self.command("just", "verify-tools", reject="require buf:")
        before = self.tree()
        (self.root / ROUTES).unlink()
        self.command("just", "check", reject=str(ROUTES))
        self.command("just", "generate")
        self.command(*CHECK)
        self.assertEqual(self.tree(), before)
        (self.root / "api/http/standalone.api").unlink()
        self.command(*CHECK, reject="Missing contract api/http/standalone.api")
        self.copy("api/http/standalone.api", "api/proto")
        self.command("just", "generate", "http")
        self.command("just", "generate", reject="require buf:")

    def test_events_only(self):
        self.copy(FIXTURE / "api/events")
        self.command("just", "generate", reject="require buf:")
        self.enable("buf")
        self.command(*CHECK, reject="require protoc-gen-go:")
        self.enable("protoc-gen-go")
        self.command("just", "generate")
        self.assertEqual((self.root / EVENT).read_bytes(), EVENT.read_bytes())
        self.command(*CHECK)
        self.copy("api/proto", "api/http")
        self.command("just", "generate", "events")

    def test_rpc_preflight(self):
        self.copy("api", "services/standalone", "internal/gen")
        (self.root / ROUTES).unlink()
        self.enable(*RPC)
        for name in sorted(RPC):
            with self.subTest(tool=name):
                (self.bin / name).unlink()
                for args in (("just", "verify-tools"), ("just", "generate"), CHECK):
                    self.command(*args, reject=f"require {name}:")
                self.enable(name)
        self.command("just", "verify-tools")
        self.command("just", "generate")
        self.assertEqual((self.root / ROUTES).read_bytes(), ROUTES.read_bytes())

    def test_verified_builds(self):
        self.enable(*RPC)
        verify = ("just", "verify-tools")
        self.command("go", "mod", "edit", "-go=1.26.0")
        self.command(*verify, reject="require go1.26.0")
        self.copy("go.mod")
        for edits, reason in [
            (["-require=golang.org/x/net@v0.0.0"], "unverified module golang.org/x/net"),
            (["-replace=go.opentelemetry.io/otel=../otel"], "without replacements"),
            (["-go=1.26.0"], "Go version differs"),
            (["-droptool=golang.org/x/vuln/cmd/govulncheck", "-tool=fixture.invalid/other"], "pinned tools"),
        ]:
            with self.subTest(edits=edits):
                self.command("go", "-C", "dev/tools", "mod", "edit", *edits)
                self.command(*verify, reject=reason)
                self.copy("dev/tools/go.mod")
        sums = self.root / "dev/tools/go.sum"
        sums.write_text("".join(line for line in sums.read_text().splitlines(True)
                                if not line.startswith("go.opentelemetry.io/otel/sdk ")))
        self.command(*verify, reject="unverified module go.opentelemetry.io/otel/sdk")
        self.copy("dev/tools/go.sum")
        (self.bin / "protoc-gen-go").unlink()
        (self.bin / "protoc-gen-go").symlink_to(self.bin / "protoc-gen-go-grpc")
        self.command(*verify, reject="protoc-gen-go: package")

    def test_invitations_regenerate_and_serve_the_protected_operation(self):
        self.enable("goctl")
        spec = Path("tests/adoption/invitations.api")
        example = spec.with_suffix("")
        handler = example / "internal/handler"
        routes = handler / "routes.go"
        types = example / "internal/types/types.go"
        self.copy(spec, example, "internal/platform", "api/http", "services/standalone", "services/quotes")
        self.edit(handler / "invitations.go", "var req types.CreateInvitationRequest",
                  'w.Header().Set("X-Example", "edited")\n\t\tvar req types.CreateInvitationRequest')
        before = self.tree()
        for _ in range(2):
            (self.root / routes).unlink()
            (self.root / types).unlink()
            self.command("just", "generate", "http")
            self.assertEqual(self.tree(), before)
        self.command(*CHECK, "http")
        result = self.command("go", "test", "-count=1", "-json", "./" + str(handler))
        events = [json.loads(line) for line in result.splitlines() if line.startswith("{")]
        self.assertEqual([e["Action"] for e in events if e.get("Test") == "TestInvitations"
                          and e["Action"] in {"run", "pass", "fail", "skip"}], ["run", "pass"])

        self.edit(spec, "@handler CreateInvitation",
                  "@handler Unfinished\n    post /v1/unfinished (CreateInvitationRequest) returns (Created)\n\n"
                  "    @handler CreateInvitation")
        self.command(*CHECK, "http", reject=str(routes))
        changed = self.tree()
        self.command("just", "generate", "http")
        registration = (self.root / routes).read_bytes()
        self.assertIn(b"UnfinishedHandler", registration)
        self.assertEqual(self.tree(), changed | {routes: registration})
        self.command("go", "build", "./" + str(handler), reject="undefined: UnfinishedHandler")

    def test_regeneration_and_unimplemented_operations(self):
        self.enable(*RPC)
        self.copy("api", "services/standalone", "services/quotes", "services/rates", "internal/gen",
                  "internal/platform", FIXTURE / "api", FIXTURE / "internal/gen", FIXTURE / "services/orders/migrations")
        self.edit("services/standalone/internal/handler/doublehandler.go", "var req types.DoubleRequest",
                  'w.Header().Set("X-Example", "edited")\n\t\tvar req types.DoubleRequest')
        before = self.tree()
        for _ in range(2):
            self.command("just", "generate")
            self.assertEqual(self.tree(), before)
        self.edit("api/http/standalone.api", "@handler Double",
                  "@handler Unfinished\n    post /v1/unfinished (DoubleRequest) returns (DoubleResponse)\n\n    @handler Double")
        self.command("just", "check", reject=str(ROUTES))
        changed = self.tree()
        self.command("just", "generate", "http")
        routes = (self.root / ROUTES).read_bytes()
        self.assertIn(b"UnfinishedHandler", routes)
        self.assertEqual(self.tree(), changed | {ROUTES: routes})
        self.command("go", "build", "./services/standalone/internal/handler", reject="undefined: UnfinishedHandler")
        self.edit("api/proto/rates/v1/rates.proto", "service RatesService {",
                  "service RatesService {\n  rpc Unfinished(GetRateRequest) returns (GetRateResponse);")
        self.command("just", "generate", "rpc")
        self.assertEqual((self.root / EVENT).read_bytes(), before[EVENT])
        self.command("go", "build", "./services/rates/internal/server", reject="undefined: logic.NewUnfinishedLogic")
        wire = Path("internal/gen/ratesv1/rates.pb.go")
        current = self.tree()
        (self.root / wire).unlink()
        self.command("just", "generate", "rpc")
        self.assertEqual(self.tree(), current)
        extra = self.root / wire.with_name("unexpected.pb.go")
        extra.write_text("package ratesv1\n")
        self.command("just", "generate", reject="Review unexpected binding")


if __name__ == "__main__":
    unittest.main()
