"""Reference project selection, named checks and independent adoption receipts."""
import json
import os
from pathlib import Path
import re
import subprocess
import time

from contracts import contract_path, git
from verify import ENV, active_packages, require, revision, write


PROSE = re.compile(
    r"(?:CHANGELOG|AGENTS|\.github/workflows/README|dev/README|"
    r"docs/(?:patterns/research/[a-z0-9-]+|(?:architecture|development|patterns|operations)/README|"
    r"decisions/(?:[a-z0-9-]+|README)|technology|roadmap)|api/foundation|tests/(?:repository(?:-build)?|foundation)|"
    r"(?:tests(?:/compatibility)?|api(?:/(?:events|http|proto))?|services(?:/[a-z0-9]+)?|"
    r"internal/(?:shared|gen|platform(?:/(?:cache|identity|inbox|observability|outbox|postgres|redis|testkit))?))/README)\.md"
)


DATA_SECTION = re.compile(
    rb"""(?i)(?:^|[\s,{])["']?(?:postgres|cache|jobs|outbox|inbox|jetstream|messaging)["']?\s*:""")


def data_input(path, old):
    if path.endswith(".sql") or path in {"go.mod", "go.sum", "build/Dockerfile", "build/docker-bake.hcl",
                                       ".dockerignore", "justfile", "dev/postgres.just"}:
        return True
    if path.startswith(("tests/adoption/testdata/", "tests/integration/", "dev/migrate/",
                        "internal/gen/events/")):
        return True
    if path.startswith("api/events/") and path.endswith(".proto"):
        return True
    if path.startswith(("internal/platform/postgres/", "internal/platform/redis/", "internal/platform/web/", "internal/platform/local/",
                        "dev/generator/", "dev/repo/")) and path.endswith(".go"):
        return True
    if path.startswith(("dev/templates/goctl/api/", "dev/templates/api-", "dev/templates/main.",
                        "dev/templates/service.", "dev/templates/config.", "dev/templates/context.",
                        "dev/templates/durable", "dev/templates/task", "dev/templates/buf.")):
        return True
    owner = re.match(r"services/([a-z][a-z0-9]*)/", path)
    if owner and not PROSE.fullmatch(path):
        root = Path("services", owner[1])
        if old.strip(b"0") and re.fullmatch(r"services/\w+/etc/[^/]+\.yaml", path):
            if DATA_SECTION.search(git("cat-file", "blob", old)):
                return True
        return (root / "migrations").exists() or (root / "postgres.json").exists() or any(
            DATA_SECTION.search(config.read_bytes()) for config in (root / "etc").glob("*.yaml"))
    return False


def service_tests():
    policy = json.loads(Path("dev/policy/service-tests.json").read_bytes())
    require(policy and any(policy.values()), "Missing service test policy")
    for path, names in policy.items():
        require(path.endswith(".go") and isinstance(names, list)
                and all(isinstance(name, str) and name.startswith("Test") for name in names),
                "Check the editable service files and their required tests")
    return policy


def contract_files():
    sources, generated = set(), set()
    for path in Path("services").glob("*/service.profile"):
        require(path.is_file() and not path.is_symlink(), f"Expected a regular profile: {path}")
        data = json.loads(path.read_bytes())
        name = path.parent.name
        require(data["name"] == name, f"Profile owner mismatch: {path}")
        if source := contract_path(name, data["kind"]):
            sources.add(source)
        generated.update(data.get("generated", {}))
    return sources, generated


def profile(inputs):
    raw = git("diff", "--raw", "--no-abbrev", "--no-renames", "-z", inputs["base"], inputs["tested"], "--")
    if not raw:
        return "full", "empty comparison"
    fields = raw.split(b"\0")
    require(fields.pop() == b"" and len(fields) % 2 == 0, "Invalid Git diff")
    packages = {str(Path(path).parent) for path in service_tests()}
    sources, generated = contract_files()
    kinds, images = set(), set()
    active, smoke = [], []
    for header, filename in zip(fields[::2], fields[1::2], strict=True):
        before, after, old, new, status = header.split()
        if (before, after, status) not in ((b":000000", b"100644", b"A"),
                                           (b":100644", b"100644", b"M")):
            return "full", "deletion, move or file mode change"
        path = os.fsdecode(filename)
        if re.fullmatch(r"tests/adoption/testdata/(notes)/services/\1/migrations/[^/]+\.sql", path):
            kinds.add("data")
            continue
        if data_input(path, old):
            return "full", "data, messaging, distribution or verification input"
        if PROSE.fullmatch(path):
            if any(b"//go:embed" in f.read_bytes()
                   for directory in Path(path).parents for f in directory.glob("*.go")):
                return "full", "possible embedded document"
            continue
        if status == b"M" and (path in sources or path in generated):
            kinds.add("contracts")
            if path in generated:
                active.append(path)
            continue
        if status == b"M" and re.fullmatch(r"services/[a-z][a-z0-9]*/service\.profile", path):
            previous, current = (json.loads(git("cat-file", "blob", oid)) for oid in (old, new))
            if previous.pop("generated", {}).keys() != current.pop("generated", {}).keys() or previous != current:
                return "full", "service topology or ownership changed"
            kinds.add("contracts")
            continue
        if status == b"M" and path == "deploy/compose.yaml":
            kinds.add("images")
            images.add("*")
            continue
        config = re.fullmatch(r"services/([a-z][a-z0-9]*)/(?:etc/([a-z0-9-]+)\.yaml|smoke/([a-z0-9-]+)/smoke_test\.go)", path)
        if status == b"M" and config:
            kinds.add("images")
            images.add(config[1] + "/" + (config[2] or config[3]))
            if config[3]:
                smoke.append(path)
            continue
        if (status == b"M" and path.startswith("dev/templates/") and path.endswith((".tmpl", ".tpl"))
                and path != "dev/templates/product-generator.go.tmpl"):
            kinds.add("generation")
            continue
        if not re.fullmatch(r"[\w/]+/[a-zA-Z0-9][a-zA-Z0-9_]*\.go", path, re.ASCII):
            return "full", "change outside approved paths"
        directory = str(Path(path).parent)
        if directory not in packages:
            return "full", "unknown package or distribution code"
        kinds.add("service")
        for oid in ([old, new] if status == b"M" else [new]):
            data = git("cat-file", "blob", oid)
            if re.search(rb"//(?:go:|\s*\+build)|Code generated", data):
                return "full", "generated source or Go directive"
        active.append(path)
    if not kinds:
        return "docs", "documentation only"
    if len(kinds) != 1:
        return "full", "mixed changes"
    name, = kinds
    if ENV.get("REPO_SCRATCH"):
        write(Path(ENV["REPO_SCRATCH"], "scope.json"),
              dict(files=sorted(active), smoke=sorted(smoke), images=sorted(images),
                   image_mode="runtime" if images else None))
    return name, f"{name} inputs with optional documentation"


def check_packages(files, *, smoke=False):
    flags = ["-tags=smoke"] if smoke else []
    packages = active_packages(files, smoke=smoke)
    if not packages:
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
    required.update({(root + "/dev/generator", "TestProjectUsesOnlyCommittedProductFiles"),
                     (root + "/dev/generator", "TestProjectUsesOnlyCommittedProductFiles/dirty_component_selection"),
                     (root + "/dev/generator", "TestProjectUsesOnlyCommittedProductFiles/failed_staging"),
                     (root + "/dev/generator", "TestProjectRejectsRecursiveExportAndLocalReplacement")})
    for path, names in service_tests().items():
        require(Path(path).is_file(), f"Missing editable service file {path}")
        required.update((root + "/" + str(Path(path).parent), name) for name in names)
    require(stage in ("plain", "source", "service", "contracts", "generation", "images"),
            "Unknown test stage")
    suites = {}
    if stage != "source":
        suites["ordinary"] = (["./..."], required)
    if stage in ("source", "service", "generation"):
        suites["race"] = (["-race", "./..."], required)
    if stage != "plain":
        names = Path("dev/policy/contract-tests.txt").read_text().splitlines()
        require(names and all(names) and len(names) == len(set(names)), "Missing or duplicate contract tests")
        suites["process"] = (["-tags", "foundation", "./tests/contract"], {
            (root + "/tests/contract", name) for name in names})
        if "race" in suites:
            suites["contract"] = suites["process"]
    if stage in ("source", "generation"):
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
        require(phases.read_text().splitlines() == [
            "plain", "source", "contracts", "data", "messaging", "security", "images"],
                "Incomplete parallel template verification")
        write(folder / "product.json", product)
        phases.write_text("plain\nsource\ncontracts\ndata\nmessaging\nproduct\nsecurity\nimages\n")
    elif cmd == "check-export":
        root = Path(args[0])
        files = json.loads((root / ".foundation-files.json").read_bytes())["files"]
        for guide, source in (("README.md", "product.md"), ("SECURITY.md", "product-security.md")):
            require((root / guide).read_bytes() == Path("dev/templates", source).read_bytes(),
                    "Product guide no longer matches its template")
        require(not any(PROSE.fullmatch(path) for path in files),
                "A documentation shortcut now overlaps the product inventory")
    elif cmd == "scope":
        scope(Path(args[0]))
    else:
        raise SystemExit("Unknown template command")
