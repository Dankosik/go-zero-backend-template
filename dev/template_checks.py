"""Reference project selection, named checks and independent adoption receipts."""
import json
import os
from pathlib import Path
import re
import subprocess
import time

from verify import ENV, active_packages, output, require, revision, suite, write


PROSE = re.compile(
    r"(?:README|CHANGELOG|AGENTS|SECURITY|\.github/workflows/README|dev/README|"
    r"docs/(?:patterns/research/[a-z0-9-]+|(?:architecture|development|patterns|operations)/README|"
    r"decisions/(?:[a-z0-9-]+|README)|technology|roadmap)|api/foundation|tests/(?:repository(?:-build)?|foundation)|"
    r"(?:tests(?:/compatibility)?|api(?:/(?:events|http|proto))?|services(?:/[a-z0-9]+)?|"
    r"internal/(?:shared|gen|platform(?:/[a-z0-9-]+)?))/README)\.md"
)


def service_tests():
    policy = json.loads(Path("dev/policy/service-tests.json").read_bytes())
    require(policy and any(policy.values()), "Missing service test policy")
    for path, names in policy.items():
        require(path.endswith(".go") and isinstance(names, list)
                and all(isinstance(name, str) and name.startswith("Test") for name in names),
                "Check the editable service files and their required tests")
    return policy


def profile(inputs):
    raw = subprocess.check_output([
        "git", "diff", "--raw", "--no-abbrev", "--no-renames", "-z",
        inputs["base"], inputs["tested"], "--"])
    if not raw:
        return "full", "empty comparison"
    fields = raw.split(b"\0")
    require(fields.pop() == b"" and len(fields) % 2 == 0, "Invalid Git diff")
    packages = {str(Path(path).parent) for path in service_tests()}
    name, reason = select_checks(fields, packages)
    if name == "full" and ENV.get("REPO_SCRATCH"):
        changed = {os.fsdecode(path) for header, path in zip(fields[::2], fields[1::2], strict=True)
                   if header.endswith((b" A", b" M")) and path.endswith(b".go")}
        check_packages({p for p in changed if str(Path(p).parent) in packages}, lint=False)
    return name, reason


def select_checks(fields, packages):
    checks, active, smoke, images = set(), [], [], set()
    for header, filename in zip(fields[::2], fields[1::2], strict=True):
        before, after, old, new, status = header.split()
        if (before, after, status) not in ((b":000000", b"100644", b"A"),
                                           (b":100644", b"100644", b"M")):
            return "full", "deletion, move or file mode change"
        path = os.fsdecode(filename)
        if PROSE.fullmatch(path):
            if any(b"//go:embed" in f.read_bytes()
                   for directory in Path(path).parents for f in directory.glob("*.go")):
                return "full", "possible embedded document"
            continue
        if re.fullmatch(r"api/(?:http/\w+\.api|proto/[\w/]+\.proto)|services/\w+/service\.profile", path):
            if path.endswith(".profile"):
                if status != b"M":
                    return "full", "new service"
                previous, current = (json.loads(subprocess.check_output(["git", "cat-file", "blob", oid]))
                                     for oid in (old, new))
                if any(previous.get(k) != current.get(k) for k in ("kind", "name", "rpcClient")):
                    return "full", "service topology changed"
            checks.add("contracts")
            continue
        if re.fullmatch(r"internal/gen/\w+/\w+\.pb\.go|services/\w+/internal/(?:handler/routes|types/types|server/\w+)\.go", path):
            if status != b"M" or not any(
                    path in json.loads(p.read_bytes()).get("generated", {})
                    for p in Path("services").glob("*/service.profile")):
                return "full", "unrecognized generated output"
            checks.add("contracts")
            continue
        if path in ("go.mod", "go.sum"):
            checks.update(("dependencies", "contracts", "export", "race"))
            continue
        if path in ("build/Dockerfile", "build/docker-bake.hcl", ".dockerignore", "deploy/compose.yaml"):
            if path == "build/Dockerfile":
                if status != b"M":
                    return "full", "new Dockerfile"
                before_bases, after_bases = (
                    re.findall(rb"(?im)^[ \t]*FROM[ \t]+.*$", subprocess.check_output(["git", "cat-file", "blob", oid]))
                    for oid in (old, new))
                if before_bases != after_bases or any(line.endswith(b"\\") for line in after_bases):
                    return "full", "Docker base inputs changed"
            checks.update(("runtime" if path == "deploy/compose.yaml" else "images", "worker"))
            images.add("*")
            continue
        config = re.fullmatch(r"services/([a-z][a-z0-9]*)/(?:etc/([a-z0-9-]+)\.yaml|smoke/([a-z0-9-]+)/smoke_test\.go)", path)
        if config:
            checks.add("runtime")
            images.add(config[1] + "/" + (config[2] or config[3]))
            if config[3]:
                smoke.append(path)
            continue
        if (path.startswith("dev/templates/") and path.endswith((".tmpl", ".tpl"))
                and path != "dev/templates/product-generator.go.tmpl" and status == b"M"):
            checks.update(("contracts", "adoption", "export"))
            continue
        if not re.fullmatch(r"[\w/]+/[a-zA-Z0-9][a-zA-Z0-9_]*\.go", path, re.ASCII):
            return "full", "change outside approved paths"
        directory = str(Path(path).parent)
        if directory in packages:
            checks.add("service")
        elif directory in ("internal/platform/local", "internal/platform/web", "internal/platform/peer"):
            checks.update(("service", "race", "export"))
        elif directory == "dev/generator" and Path(path).name in (
                "render.go", "publish.go", "publish_test.go", "boundaries.go", "boundaries_test.go"):
            checks.update(("contracts", "adoption", "export"))
        else:
            return "full", "unknown package or distribution code"
        for oid in ([old, new] if status == b"M" else [new]):
            data = subprocess.check_output(["git", "cat-file", "blob", oid])
            if re.search(rb"//(?:go:|\s*\+build)|Code generated", data):
                return "full", "generated source or Go directive"
            if not path.endswith("_test.go") or re.search(rb"\b(?:go|chan|sync|atomic|context|time|Parallel|RunParallel)\b", data):
                checks.add("race")
        active.append(path)
    if not checks:
        return "docs", "documentation only"
    if "runtime" in checks and checks - {"runtime", "worker"}:
        checks.remove("runtime")
        checks.add("images")
    if ENV.get("REPO_SCRATCH"):
        write(Path(ENV["REPO_SCRATCH"], "scope.json"),
              dict(files=sorted(active), smoke=sorted(smoke), images=sorted(images),
                   boundary_check=bool(smoke) and checks <= {"runtime", "images", "worker"}))
    return "+".join(sorted(checks)), "combined checks for the tested diff"


def check_packages(files, *, smoke=False, lint=True):
    flags = ["-tags=smoke"] if smoke else []
    packages = active_packages(files, smoke=smoke)
    if not packages or not lint:
        return
    print("Checking " + " ".join(packages), flush=True)
    lint_flags = ["--build-tags=smoke"] if smoke else []
    for command in (["go", "vet", *flags], ["golangci-lint", "run", "--timeout=6m", *lint_flags]):
        start = time.monotonic()
        subprocess.run([*command, *packages], check=True)
        print(f"Finished {' '.join(command)} in {time.monotonic() - start:.1f}s", flush=True)


def active_sources(files):
    dirs = {str(Path(path).parent) for path in service_tests()}
    dirs.update(("internal/platform/local", "internal/platform/web", "internal/platform/peer", "dev/generator"))
    active_packages({p for p in files if str(Path(p).parent) in dirs})


def scope(folder):
    scratch = Path(ENV["REPO_SCRATCH"])
    selected = json.loads((scratch / "scope.json").read_bytes())
    check_packages(set(selected["files"]))
    check_packages(set(selected["smoke"]), smoke=True)
    if selected["boundary_check"]:
        suite("boundaries", ["-run", "^TestRepositoryImportBoundaries$", "./dev/generator"],
              {(output("go", "list", "-m") + "/dev/generator", "TestRepositoryImportBoundaries")})
    wanted = set(selected["images"])
    if wanted:
        plan = json.loads((folder / "plan.json").read_bytes())
        targets = {t["id"]: t for t in plan["targets"]}
        require(wanted - {"*"} <= targets.keys(), "Unknown image target")
        if "*" in wanted:
            wanted = set(targets)
        consumers = {key for key, t in targets.items() if wanted.intersection(t["peers"] or [])}
        wanted.update(consumers)
        for key in list(wanted):
            wanted.update(targets[key]["peers"] or [])
        plan["targets"] = [t for t in plan["targets"] if t["id"] in wanted]
        directory = scratch / "images"
        directory.mkdir()
        write(directory / "plan.json", plan)
        print("Selected images " + " ".join(sorted(wanted)), flush=True)


def test_suites(root, stage, required):
    required.add((root + "/dev/generator", "TestProjectUsesOnlyCommittedProductFiles"))
    for path, names in service_tests().items():
        require(Path(path).is_file(), f"Missing editable service file {path}")
        required.update((root + "/" + str(Path(path).parent), name) for name in names)
    focused = stage.split("+")
    require(stage in ("plain", "source") or set(focused) <= {
        "service", "race", "contracts", "adoption", "export", "images", "worker", "dependencies"
    }, "Unknown test stage")
    suites = {"race": (["-race", "./..."], required)} if stage == "source" else {
        "ordinary": (["./..."], required)}
    if "race" in focused:
        suites["race"] = (["-race", "./..."], required)
    if stage != "plain":
        names = Path("dev/policy/contract-tests.txt").read_text().splitlines()
        require(names and all(names) and len(names) == len(set(names)), "Missing or duplicate contract tests")
        suites["process"] = (["-tags", "foundation", "./tests/contract"], {
            (root + "/tests/contract", name) for name in names})
        if "race" in suites:
            suites["contract"] = suites["process"]
    if stage == "source" or "adoption" in focused:
        suites["adoption"] = (["-tags", "foundation", "./tests/adoption"],
                              {(root + "/tests/adoption", "TestAdopt")})
    return suites


def main(cmd, *args):
    if cmd == "join":
        folder, scratch = Path(args[0]), Path(ENV["REPO_SCRATCH"])
        receipt = scratch / "product"
        require({f.name for f in receipt.iterdir()} == {"inputs.json", "product.json"}
                and all(f.is_file() and not f.is_symlink() for f in receipt.iterdir()),
                "Expected only the scanned inputs and product receipt")
        inputs = json.loads((folder / "inputs.json").read_bytes())
        require(inputs == revision("hosted") == json.loads((receipt / "inputs.json").read_bytes())
                and inputs["mode"] == "template" and inputs["event"] == "workflow_dispatch"
                and inputs["workflow"] == f'{inputs["repository"]}/.github/workflows/ci.yml@{inputs["ref"]}'
                and inputs["workflow_sha"] == inputs["tested"] and inputs["attempt"] > 0
                and inputs["repository_id"] and inputs["run_id"].isdigit(),
                "Product verification came from a different revision, run or attempt")
        product = json.loads((receipt / "product.json").read_bytes())
        targets = product["targets"]
        require(product["source_commit"] == inputs["tested"] and product["status"] == "pass"
                and len(targets) == 2 and {t["id"] for t in targets} == {"meter/meter", "clock/clock"}
                and all(re.fullmatch("[0-9a-f]{40}", t["revision"]) and
                        re.fullmatch("sha256:[0-9a-f]{64}", t["manifest"]) for t in targets)
                and product["plain"] == dict(network="none", target="meter/meter", probe="TestSmoke")
                and product["modules"] == ["example.org/measure", "example.net/events"]
                and product["generation"]["platform"] == "linux/amd64"
                and product["generation"]["mounts"] == ["product", "scratch"],
                "Incomplete or stale product verification")
        phases = scratch / "phases"
        require(phases.read_text().splitlines() == ["plain", "source", "contracts", "security", "images"],
                "Incomplete parallel template verification")
        write(folder / "product.json", product)
        phases.write_text("plain\nsource\ncontracts\nproduct\nsecurity\nimages\n")
    elif cmd == "check-export":
        root = Path(args[0])
        files = json.loads((root / ".foundation-files.json").read_bytes())["files"]
        for guide, source in (("README.md", "product.md"), ("SECURITY.md", "product-security.md")):
            require((root / guide).read_bytes() == Path("dev/templates", source).read_bytes(),
                    "Product guide no longer matches its template")
        require(not any(PROSE.fullmatch(path) for path in files.keys() - {"README.md", "SECURITY.md"}),
                "A documentation shortcut now overlaps the product inventory")
    elif cmd == "scope":
        scope(Path(args[0]))
    else:
        raise SystemExit("Unknown template command")
