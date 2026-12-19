"""Revision, tool and named test evidence for the repository gate."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
import tomllib

ENV = os.environ


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def write(path, data):
    with path.open("x") as f:
        json.dump(data, f, sort_keys=True, indent=2)
        f.write("\n")


def digest(path):
    with Path(path).open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def commit(sha):
    require(isinstance(sha, str) and re.fullmatch("[0-9a-f]{40}", sha),
            "Expected a full commit SHA")
    actual = output("git", "rev-parse", "--verify", "--end-of-options", sha + "^{commit}")
    require(actual == sha, "Expected a commit, not a tag object")
    return sha


def revision(action, base=None):
    tested = commit(output("git", "rev-parse", "HEAD"))
    parents = output("git", "show", "-s", "--format=%P", tested).split()
    mode = Path("dev/policy/mode").read_text().strip()
    require(mode in ("template", "product"), "Invalid repository mode")
    require((mode == "product") == Path(".foundation.json").is_file(),
            "Repository mode and provenance disagree")
    require(output("git", "rev-parse", "--is-shallow-repository") == "false",
            "Fetch full history before verification")
    head = None
    event = "local"
    if action == "hosted":
        event = ENV["GITHUB_EVENT_NAME"]
        payload = json.loads(Path(ENV["GITHUB_EVENT_PATH"]).read_bytes())
        require(tested == ENV["GITHUB_SHA"], "Checkout does not match this run")
        if event == "pull_request":
            pr = payload["pull_request"]
            base, head = pr["base"]["sha"], pr["head"]["sha"]
            require(parents == [commit(base), commit(head)], "Stale PR merge or head")
        elif event == "merge_group":
            group = payload["merge_group"]
            base = commit(group["base_sha"])
            require(tested == group["head_sha"], "Unexpected merge group revision")
        elif event == "push":
            require(payload["ref"] == "refs/heads/main" and payload["after"] == tested
                    and not payload["deleted"], "Unexpected push")
            base = payload["before"]
            if base == "0" * 40:
                require(payload["created"], "Missing previous push revision")
                base = None
        elif event == "workflow_dispatch":
            base = payload["inputs"]["base"]
        elif event == "schedule":
            require(ENV["GITHUB_REF"] == "refs/heads/main" and ENV["GITHUB_REF_PROTECTED"] == "true",
                    "Nightly verification requires protected main")
            base = commit(ENV["NIGHTLY_BASE"])
        else:
            raise SystemExit("Unsupported GitHub event")
    if action == "candidate" and ENV.get("GITHUB_ACTIONS") == "true":
        require(ENV["GITHUB_EVENT_NAME"] == "workflow_dispatch"
                and ENV["GITHUB_REF"] == "refs/heads/main" and ENV["GITHUB_REF_PROTECTED"] == "true"
                and tested == ENV["GITHUB_SHA"], "Candidates require a dispatch on protected main")
        event = "workflow_dispatch"
    if action not in ("security", "images", "product"):
        if base is None:
            require(not parents and action in ("bootstrap", "hosted"),
                    "Bootstrap requires a genuine root commit. Supply the previous revision.")
        else:
            require(commit(base) != tested, "Refusing to compare the revision with itself")
            subprocess.run(["git", "merge-base", "--is-ancestor", base, tested], check=True)
    require(not output("git", "status", "--porcelain", "--untracked-files=all"),
            "Verification requires a clean checkout, including untracked files")
    return dict(schema=1, mode=mode, action=action, event=event, tested=tested,
                subject=ENV.get("REPO_CANDIDATE_ID") if action == "candidate" else None,
                version=ENV.get("REPO_CANDIDATE_VERSION") if action == "candidate" else None,
                tree=output("git", "rev-parse", "HEAD^{tree}"), base=base, head=head,
                repository=ENV.get("GITHUB_REPOSITORY", "local"),
                repository_id=ENV.get("GITHUB_REPOSITORY_ID"),
                run_id=ENV.get("GITHUB_RUN_ID", "local"), attempt=int(ENV.get("GITHUB_RUN_ATTEMPT", 1)),
                workflow=ENV.get("GITHUB_WORKFLOW_REF"), workflow_sha=ENV.get("GITHUB_WORKFLOW_SHA"),
                ref=ENV.get("GITHUB_REF"), policy=digest("dev/policy/mode"))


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
    event = inputs["event"]
    if event == "push":
        return "integrity", "main push"
    if inputs["mode"] == "product" or event in ("schedule", "workflow_dispatch"):
        return "full", "product or explicit full verification"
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
    if not files:
        return
    flags = ["-tags=smoke"] if smoke else []
    packages = sorted({"./" + str(Path(path).parent) for path in files})
    template = "".join("{{range ." + field + "}}{{$.Dir}}/{{.}}{{\"\\n\"}}{{end}}"
                       for field in ("GoFiles", "TestGoFiles", "XTestGoFiles"))
    included = output("go", "list", "-mod=readonly", *flags, "-f", template, *packages)
    missing = files - {os.path.relpath(Path(f).resolve(strict=True)) for f in included.splitlines() if f}
    require(not missing, f"Changed Go files are inactive: {sorted(missing)}")
    if not lint:
        return
    print("Checking " + " ".join(packages), flush=True)
    lint_flags = ["--build-tags=smoke"] if smoke else []
    for command in (["go", "vet", *flags], ["golangci-lint", "run", "--timeout=6m", *lint_flags]):
        start = time.monotonic()
        subprocess.run([*command, *packages], check=True)
        print(f"Finished {' '.join(command)} in {time.monotonic() - start:.1f}s", flush=True)


def active_smoke(folder):
    inputs = json.loads((folder / "inputs.json").read_bytes())
    revisions = [inputs["tested"]]
    if inputs["base"]:
        revisions.insert(0, inputs["base"])
    paths = subprocess.check_output([
        "git", "diff-tree", "--root", "--no-commit-id", "-r", "--no-renames", "--diff-filter=AMT",
        "--name-only", "-z", *revisions, "--", "internal/probe/*.go", "dev/internal/probe/*.go",
        "services/*/smoke/*.go"])
    check_packages({os.fsdecode(p) for p in paths.split(b"\0") if p}, smoke=True, lint=False)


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


def locked_tools():
    pins = tomllib.loads(Path("mise.toml").read_text())["tools"]
    locked = tomllib.loads(Path("mise.lock").read_text())["tools"]
    expected = {"go", "just", "protoc", "buf", "golangci-lint", "actionlint", "shellcheck", "zizmor",
                "gitleaks", "osv-scanner", "syft", "grype", "cosign", "jq", "lychee"}
    require(pins.keys() == locked.keys() == expected, "Unexpected tool set in mise.toml or mise.lock")
    for name, version in pins.items():
        entry, = locked[name]
        require(entry["version"] == version, f"mise.lock does not pin {name}")
        for platform in ("linux-x64", "macos-arm64"):
            record = entry.get("platforms." + platform, {})
            require(record.get("url", "").startswith("https://") and
                    record.get("url_api", "https://").startswith("https://") and
                    re.fullmatch(r"sha256:[0-9a-f]{64}|sha512:[0-9a-f]{128}", record.get("checksum", "")),
                    f"Unverified installation source for {name} on {platform}")
    output("mise", "lock", "--check", "--platform", "linux-x64,macos-arm64")
    return pins


def tools():
    pins = locked_tools()
    versions = {}
    for name, version in pins.items():
        exe = shutil.which(name)
        require(exe and Path(exe).samefile(output("mise", "which", name)),
                f"Unexpected {name} on PATH, use the locked mise tools")
        versions[name] = dict(version=version, sha256=digest(exe))
    declared = output("go", "-C", "dev/tools", "list", "-mod=readonly",
                      "-f", "{{.ImportPath}} {{.Module.Path}} {{.Module.Version}}", "tool")
    commands = [(Path(pkg).name, pkg, module, version)
                for pkg, module, version in (line.split() for line in declared.splitlines())]
    require({c[0] for c in commands} == {"goctl", "protoc-gen-go", "protoc-gen-go-grpc", "govulncheck"}
            and len(commands) == 4, "Unexpected Go tool declarations")
    commands.extend([
        ("go-licenses", "github.com/google/go-licenses/v2", "github.com/google/go-licenses/v2", "v2.0.1"),
        ("skopeo", "go.podman.io/skopeo/cmd/skopeo", "go.podman.io/skopeo", "v1.25.2"),
    ])
    for name, pkg, module, version in commands:
        exe = Path(".tools/bin", name)
        require(exe.is_file() and exe.samefile(shutil.which(name) or "."),
                f"Missing project tool {name}, run just tools and just audit-tools")
        info = json.loads(output("go", "version", "-m", "-json", str(exe)))
        require(info["GoVersion"] == "go" + pins["go"] and info["Path"] == pkg and
                info["Main"]["Path"] == module and info["Main"]["Version"] == version
                and not info["Main"].get("Replace"),
                f"{name} has unexpected build information")
        versions[name] = dict(version=version, sha256=digest(exe))
    versions["docker"] = output("docker", "version", "--format", "{{.Server.Version}}")
    versions["compose"] = output("docker", "compose", "version", "--short")
    versions["buildx"] = output("docker", "buildx", "version")
    versions["mise"] = output("mise", "--version")
    versions["python"] = sys.version.split()[0]
    manifests = {p: digest(p) for p in ("go.mod", "go.sum", "mise.toml", "mise.lock",
                                        "dev/tools/go.mod", "dev/tools/go.sum",
                                        "build/Dockerfile", "build/docker-bake.hcl", "build/images.lock.json")}
    return dict(tools=versions, manifests=manifests,
                modules=output("go", "list", "-mod=readonly", "-m", "all").splitlines(),
                tool_modules=output("go", "-C", "dev/tools", "list", "-mod=readonly", "-m", "all").splitlines())


def suite(name, args, expected):
    started = time.monotonic()
    command = ["go", "test", "-mod=readonly", "-count=1", "-json", *args]
    events = Path(ENV["REPO_SCRATCH"], name + ".jsonl")
    env = ENV.copy()
    env["GOFLAGS"] = "-race" if name == "contract" else ""
    print("+", "GOFLAGS=" + env["GOFLAGS"], *command, flush=True)
    with events.open("xb") as log:
        process = subprocess.run(command, env=env, stdout=log)
    opened, packages, empty = set(), set(), set()
    runs, passed = set(), set()
    with events.open() as log:
        for line in log:
            require(line.endswith("\n"), f"Truncated test output for {name}")
            event = json.loads(line)
            action = event["Action"]
            package, test = event.get("Package"), event.get("Test")
            if action in ("fail", "build-fail"):
                raise SystemExit(f"{name} failed in {package or event.get('ImportPath')} {test or ''}. "
                                 "Reproduce with the command above.")
            if not test:
                if action == "start":
                    require(package and package not in opened | packages | empty,
                            f"Duplicate or missing package in {name}: {package}")
                    opened.add(package)
                elif action in ("pass", "skip"):
                    require(package in opened, f"Unexpected package result in {name}: {package}")
                    opened.remove(package)
                    (packages if action == "pass" else empty).add(package)
                continue
            key = (package, test)
            require(package in opened, f"Test outside package run: {key}")
            if action == "run":
                require(key not in runs, f"Duplicate case {key}")
                runs.add(key)
            if action == "pass":
                require(key in runs and key not in passed, f"Unexpected result {key}")
                passed.add(key)
            require(action != "skip", f"Unexpected skip {key}")
    process.check_returncode()
    require(not opened and passed and passed == runs and all(pkg in packages for pkg, _ in runs),
            f"Missing terminal results for {name}")
    require(expected <= passed, f"Missing required {name} tests: {sorted(expected - passed)}")
    print(f"{name}: {len(passed)} named passes, {len(empty)} packages without tests "
          f"({time.monotonic() - started:.1f}s)", flush=True)
    return ([dict(suite=name, package=p, name=t, status="pass") for p, t in sorted(passed)],
            dict(command=command, packages=sorted(packages), without_tests=sorted(empty),
                 goflags=env.get("GOFLAGS", "")))


def record_tests(mode, stage):
    root = output("go", "list", "-m")
    required = {(root + "/dev/generator", "TestCheckBoundariesIncludesTestImports"),
                (root + "/dev/generator", "TestPlanPreflightsAllOutputsBeforeWriting"),
                (root + "/dev/generator", "TestRepositoryImportBoundaries"),
                (root + "/dev/repo", "TestRepositoryCLI/inventory"),
                (root + "/dev/repo", "TestRepositoryCLI/context"),
                (root + "/dev/repo", "TestRepositoryCLI/embeddedPrivateAsset")}
    if mode == "template":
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
    if mode == "template" and stage != "plain":
        names = Path("dev/policy/contract-tests.txt").read_text().splitlines()
        require(names and all(names) and len(names) == len(set(names)), "Missing or duplicate contract tests")
        suites["process"] = (["-tags", "foundation", "./tests/contract"], {
            (root + "/tests/contract", name) for name in names})
        if "race" in suites:
            suites["contract"] = suites["process"]
    if mode == "template" and (stage == "source" or "adoption" in focused):
        suites["adoption"] = (["-tags", "foundation", "./tests/adoption"],
                              {(root + "/tests/adoption", "TestAdopt")})
    data = {"tests": [], "suites": {}}
    for name, (args, required) in suites.items():
        cases, meta = suite(name, args, required)
        if name == "process" and stage == "source":
            continue
        data["tests"].extend(cases)
        data["suites"][name] = meta
    write(Path(ENV["REPO_SCRATCH"], stage + ".json"), data)


def finish(folder):
    inputs = json.loads((folder / "inputs.json").read_bytes())
    require(inputs == revision(inputs["action"], inputs["base"]),
            "Checkout or verification context changed during the run")
    scratch = Path(ENV["REPO_SCRATCH"])
    phases = (scratch / "phases").read_text().splitlines()
    checks = dict(tested=inputs["tested"], attempt=inputs["attempt"], run_id=inputs["run_id"],
                  status="pass", phases=phases, tests=[], suites={}, plan=digest(folder / "plan.json"))
    for name in ("plain", "source"):
        data = json.loads((scratch / (name + ".json")).read_bytes())
        checks["tests"].extend(data["tests"])
        checks["suites"].update(data["suites"])
    write(folder / "checks.json", checks)


def main(cmd, *args):
    if cmd == "join":
        folder, scratch = Path(args[0]), Path(ENV["REPO_SCRATCH"])
        receipt = scratch / "product"
        inputs = json.loads((folder / "inputs.json").read_bytes())
        require(inputs == revision("hosted") == json.loads((receipt / "inputs.json").read_bytes()),
                "Product verification came from a different revision, run or attempt")
        product = json.loads((receipt / "product.json").read_bytes())
        targets = product["targets"]
        require(product["source_commit"] == inputs["tested"] and product["status"] == "pass"
                and len(targets) == 2 and {t["id"] for t in targets} == {"meter/meter", "clock/clock"}
                and all(re.fullmatch("[0-9a-f]{40}", t["revision"]) and
                        re.fullmatch("sha256:[0-9a-f]{64}", t["manifest"]) for t in targets)
                and product["plain"] == dict(network="none", target="meter/meter", probe="TestSmoke")
                and product["generation"]["platform"] == "linux/amd64",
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
    elif cmd == "active-smoke":
        active_smoke(Path(args[0]))
    elif cmd == "scope":
        scope(Path(args[0]))
    elif cmd == "profile":
        inputs = json.loads(Path(args[0], "inputs.json").read_bytes()) if args else revision("hosted")
        name, reason = profile(inputs)
        if args:
            require(name == ENV.get("CI_PROFILE", name), "Verification profile changed")
            print(f"Profile {name} ({reason})", file=sys.stderr)
            if ENV.get("GITHUB_STEP_SUMMARY"):
                with open(ENV["GITHUB_STEP_SUMMARY"], "a") as summary:
                    print(f"### {name} — {reason}\n", file=summary)
                    for field in ("tested", "base", "head"):
                        print(f"* {field} `{inputs[field] or '-'}`", file=summary)
                    if inputs["base"] and name != "integrity":
                        print(f"\nOn the tested checkout run `just verify-change {inputs['base']}`.\n", file=summary)
                        if inputs["event"] in ("schedule", "workflow_dispatch"):
                            print(f"If local selection is narrow, also run `just pr {inputs['base']}`.\n", file=summary)
        print(name)
    elif cmd == "inputs":
        write(Path(args[0], "inputs.json"), revision(args[1], args[2] or None))
    elif cmd == "tool-path":
        locked_tools()
        paths = output("mise", "bin-paths").splitlines()
        require(paths and all(Path(p).is_absolute() for p in paths), "Expected absolute mise tool directories")
        print(os.pathsep.join(paths))
    elif cmd == "tools":
        if args:
            write(Path(args[0], "tools.json"), tools())
        else:
            print(json.dumps(tools()["tools"], indent=2))
    elif cmd == "test":
        record_tests(*args)
    elif cmd == "finish":
        finish(Path(args[0]))
    else:
        raise SystemExit("Unknown verification command")


if __name__ == "__main__":
    main(*sys.argv[1:])
