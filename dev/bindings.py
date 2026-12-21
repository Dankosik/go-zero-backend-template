"""Reproduce the checked-in transport bindings without publishing goctl scaffolds."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import tomllib


PACKAGES = {
    "goctl": "github.com/zeromicro/go-zero/tools/goctl",
    "protoc-gen-go": "google.golang.org/protobuf/cmd/protoc-gen-go",
    "protoc-gen-go-grpc": "google.golang.org/grpc/cmd/protoc-gen-go-grpc",
    "govulncheck": "golang.org/x/vuln/cmd/govulncheck",
}
EVENT_TOOLS = {"buf", "protoc-gen-go"}
RPC_TOOLS = EVENT_TOOLS | {"protoc-gen-go-grpc"}
FULL = RPC_TOOLS | {"goctl", "protoc"}
HTTP = {
    Path("api/http/standalone.api"): Path("services/standalone"),
    Path("api/http/quotes.api"): Path("services/quotes"),
    Path("tests/adoption/invitations.api"): Path("tests/adoption/invitations"),
}
RATES = Path("api/proto/rates/v1/rates.proto")
ROOTS = (Path("."), Path("tests/adoption/testdata/messaging"), Path("tests/adoption/invitations/testdata/events"))


def require(condition, reason):
    if not condition:
        raise SystemExit(reason)


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def verify_tools(names):
    for name in sorted(names | {"go"}):
        require(shutil.which(name), f"require {name}: missing from PATH")
    mod = json.loads(output("go", "mod", "edit", "-json"))
    version = "go" + mod["Go"]
    require(output("go", "env", "GOVERSION") == version, f"require {version} from go.mod")
    if not names:
        return mod
    pins = tomllib.loads(Path("mise.toml").read_text())["tools"]
    for name, prefix in (("buf", ""), ("protoc", "libprotoc ")):
        if name in names:
            want = prefix + pins[name]
            require(output(name, "--version") == want, f"require {name} {want}")

    tools = json.loads(output("go", "-C", "dev/tools", "mod", "edit", "-json"))
    require(tools["Go"] == mod["Go"], "dev/tools/go.mod: Go version differs from go.mod")
    require(not tools.get("Replace") and
            sorted(t["Path"] for t in tools.get("Tool") or []) == sorted(PACKAGES.values()),
            "dev/tools/go.mod: expected four pinned tools without replacements")
    versions = {dep["Path"]: dep["Version"] for dep in tools["Require"]}
    sums = set(Path("dev/tools/go.sum").read_text().splitlines())
    for name in sorted(names & PACKAGES.keys()):
        info = json.loads(output("go", "version", "-m", "-json", shutil.which(name)))
        main = info["Main"]
        require(info["GoVersion"] == version and info["Path"] == PACKAGES[name] and
                main["Path"] in (info["Path"], info["Path"].removesuffix("/cmd/" + name)),
                f"{name}: package or Go version differs from dev/tools/go.mod")
        for dep in [main, *info.get("Deps", [])]:
            path, selected = dep["Path"], dep["Version"]
            require(not dep.get("Replace") and versions.get(path) == selected and
                    f"{path} {selected} {dep.get('Sum')}" in sums,
                    f"{name}: unverified module {path} {selected}")
        if name == "goctl":
            linked = {d["Path"] for d in info["Deps"]}
            require({"golang.org/x/net", "go.opentelemetry.io/otel", "go.opentelemetry.io/otel/sdk"} <= linked,
                    "goctl: missing linked modules")
            require(output(name, "--version").split()[:3] == ["goctl", "version", main["Version"][1:]],
                    "goctl version mismatch")
        elif name != "govulncheck":
            plugin = main["Version"] if name == "protoc-gen-go" else main["Version"][1:]
            require(output(name, "--version") == f"{name} {plugin}", f"{name} version mismatch")
    return mod


def goctl(stage, mod, http, rates):
    (stage / "go.mod").write_text(f"module {mod['Module']['Path']}\n\ngo {mod['Go']}\n")
    work = stage / "go.work"
    work.write_text(f"go {mod['Go']}\nuse .\n")
    env = dict(os.environ, HOME=str(stage), TMPDIR=str(stage), GOWORK=str(work))

    def run(src, service, *args):
        (stage / src.parent).mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, stage / src)
        (stage / service).mkdir(parents=True)
        subprocess.run(["goctl", *args], cwd=stage, env=env, check=True)

    files = {}
    for src in sorted(http):
        service = HTTP[src]
        run(src, service, "api", "go", "--api", src, "--dir", service)
        for name in ("handler/routes.go", "types/types.go"):
            path = service / "internal" / name
            files[path] = (stage / path).read_bytes()
    if rates:
        (stage / "internal/gen").mkdir(parents=True)
        option = "module=" + mod["Module"]["Path"] + "/internal/gen"
        run(RATES, "services/rates", "rpc", "protoc", RATES, "--proto_path=api/proto",
            "--go_out=internal/gen", "--go_opt=" + option, "--go-grpc_out=internal/gen",
            "--go-grpc_opt=" + option, "--zrpc_out=services/rates", "--client=false")
        dispatch = Path("services/rates/internal/server/ratesserviceserver.go")
        files[dispatch] = (stage / dispatch).read_bytes()
    return files


def wire(stage, root, kind, src):
    rpc = kind == "rpc"
    template = "buf.gen.yaml" if rpc else "buf.events.yaml"
    dest = root / "internal/gen"
    if not rpc:
        dest /= "events"
    files = {}
    if src:
        subprocess.run(["buf", "generate", src, "--template", template, "--output", stage], check=True)
        for generated in stage.rglob("*.pb.go"):
            path = generated.relative_to(stage)
            require(path.is_relative_to(dest) and (not rpc or not path.is_relative_to(dest / "events")),
                    f"Unexpected Buf output {path}")
            files[path] = generated.read_bytes()
        require(files, f"No bindings generated for {src}")
    for path in dest.rglob("*.go"):
        if rpc and path.is_relative_to(dest / "events"):
            continue
        require(path in files, f"Review unexpected binding {path}")
    return files


def bindings(action, surface):
    http = set()
    if surface in ("all", "http"):
        http.update(Path("api/http").glob("*.api"))
        http.update(src for src, service in HTTP.items() if service.is_dir())
    rates = surface in ("all", "rpc") and (RATES.exists() or Path("services/rates").is_dir())
    tools = {"goctl"} if http else set()
    if rates:
        tools.update(FULL)
    modules = {}
    for root in ROOTS:
        for kind, directory, plugins in (("rpc", "api/proto", RPC_TOOLS), ("events", "api/events", EVENT_TOOLS)):
            if surface in ("all", kind):
                src = root / directory
                modules[root, kind] = src if any(src.rglob("*.proto")) else None
                if modules[root, kind]:
                    tools.update(plugins)
    mod = verify_tools(tools)
    require(http <= HTTP.keys(), f"Register HTTP outputs for {http - HTTP.keys()}")
    for src in http | ({RATES} if rates else set()):
        require(src.is_file(), f"Missing contract {src}")
    with tempfile.TemporaryDirectory() as temp:
        stage = Path(temp).resolve()
        files = goctl(stage, mod, http, rates) if http or rates else {}
        for (root, kind), src in modules.items():
            files.update(wire(stage / "buf" / kind / root, root, kind, src))

    changes = {}
    for path, data in files.items():
        require(path.resolve() == Path.cwd() / path, f"Refusing symlink at {path}")
        current = path.read_bytes() if path.exists() else None
        if current != data:
            require(current is None or current.startswith(b"// Code generated by "), f"Review local file {path}")
            changes[path] = data
    if action == "check":
        require(not changes, "Stale bindings, run just generate:\n" + "\n".join(map(str, changes)))
        return
    for path, data in changes.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)


if __name__ == "__main__":
    os.environ.update(GOWORK="off", GOENV="off", GOTOOLCHAIN="local", GOFLAGS="", GOEXPERIMENT="")
    match sys.argv[1:]:
        case ["verify-tools", *names]:
            require(set(names) <= PACKAGES.keys(), "Unknown Go tool")
            verify_tools(set(names) or FULL)
        case ["generate" | "check" as action]:
            bindings(action, "all")
        case ["generate" | "check" as action, "http" | "rpc" | "events" as surface]:
            bindings(action, surface)
        case _:
            raise SystemExit("Use generate|check [http|rpc|events] or verify-tools [Go tools...]")
