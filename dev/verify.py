"""Revision, tool and named test evidence for the repository gate."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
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
                and ENV["GITHUB_REF"] == "refs/heads/main" and tested == ENV["GITHUB_SHA"],
                "Candidates require a dispatch on main")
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
    rb"(?:docs/(?:patterns/research/[a-z0-9-]+|(?:architecture|patterns|operations)/README|"
    rb"decisions/[a-z0-9-]+|technology)|(?:tests|api(?:/(?:events|http))?|services(?:/[a-z0-9]+)?|"
    rb"internal/platform/[a-z0-9-]+)/README)\.md"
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
    editable = {variant.encode() for name in service_tests()
                for variant in (name, name.removesuffix(".go") + "_test.go")}
    service = False
    for header, path in zip(fields[::2], fields[1::2], strict=True):
        before, after, old, new, status = header.split()
        if (before, after, status) not in ((b":000000", b"100644", b"A"),
                                           (b":100644", b"100644", b"M")):
            return "full", "deletion, move or file mode change"
        if PROSE.fullmatch(path):
            continue
        if path not in editable:
            return "full", "change outside approved paths"
        for oid in ([old, new] if status == b"M" else [new]):
            data = subprocess.check_output(["git", "cat-file", "blob", oid])
            if re.search(rb"//(?:go:|\s*\+build)|Code generated", data):
                return "full", "generated source or Go directive"
        service = True
    if service:
        return "service", "editable Go service files"
    return "docs", "documentation only"


def tools():
    pins = tomllib.loads(Path("mise.toml").read_text())["tools"]
    locked = tomllib.loads(Path("mise.lock").read_text())["tools"]
    require(pins.keys() == locked.keys(), "mise.lock differs from the declared tools")
    versions = {}
    for name, version in pins.items():
        entry, = locked[name]
        require(entry["version"] == version, f"mise.lock does not pin {name}")
        for platform in ("linux-x64", "macos-arm64"):
            record = entry["platforms." + platform]
            require(record["url"].startswith("https://") and
                    re.fullmatch(r"sha(256|512):[0-9a-f]+", record["checksum"]),
                    f"Unverified installation source for {name} on {platform}")
        exe = shutil.which(name)
        require(exe and Path(exe).samefile(output("mise", "which", name)),
                f"Unexpected {name} on PATH, use the locked mise tools")
        versions[name] = dict(version=version, sha256=digest(exe))
    for name, module, version in (
        ("goctl", "github.com/zeromicro/go-zero/tools/goctl", "v1.11.0"),
        ("protoc-gen-go", "google.golang.org/protobuf", "v1.36.12"),
        ("protoc-gen-go-grpc", "google.golang.org/grpc/cmd/protoc-gen-go-grpc", "v1.6.2"),
        ("go-licenses", "github.com/google/go-licenses/v2", "v2.0.1"),
        ("govulncheck", "golang.org/x/vuln", "v1.11.0"),
        ("skopeo", "go.podman.io/skopeo", "v1.25.2"),
    ):
        exe = Path(".tools/bin", name)
        require(exe.is_file() and exe.samefile(shutil.which(name) or "."),
                f"Missing project tool {name}, run just tools and just audit-tools")
        info = output("go", "version", "-m", str(exe)).splitlines()
        require(info[0].endswith("go" + pins["go"]) and
                any(line.split()[:3] == ["mod", module, version] for line in info),
                f"{name} has unexpected build information")
        versions[name] = dict(version=version, sha256=digest(exe))
    versions["docker"] = output("docker", "version", "--format", "{{.Server.Version}}")
    versions["compose"] = output("docker", "compose", "version", "--short")
    versions["buildx"] = output("docker", "buildx", "version")
    versions["mise"] = output("mise", "--version")
    versions["python"] = sys.version.split()[0]
    manifests = {p: digest(p) for p in ("go.mod", "go.sum", "mise.toml", "mise.lock",
                                        "dev/tools/goctl/go.mod.in", "dev/tools/goctl/go.sum.in",
                                        "build/Dockerfile", "build/images.lock.json")}
    return dict(tools=versions, manifests=manifests, modules=output("go", "list", "-mod=readonly",
                                                                  "-m", "all").splitlines())


def suite(name, args, expected):
    command = ["go", "test", "-mod=readonly", "-count=1", "-json", *args]
    print("+", *command, flush=True)
    events = Path(ENV["REPO_SCRATCH"], name + ".jsonl")
    env = ENV.copy()
    if name == "contract":
        env["GOFLAGS"] = "-race"
    with events.open("xb") as log:
        process = subprocess.run(command, env=env, stdout=log)
    runs, passed, packages, empty = set(), set(), set(), set()
    with events.open() as log:
        for line in log:
            event = json.loads(line)
            action = event["Action"]
            package, test = event.get("Package"), event.get("Test")
            if action in ("fail", "build-fail"):
                raise SystemExit(f"{name} failed in {package or event.get('ImportPath')} {test or ''}. "
                                 "Reproduce with the command above.")
            if not test:
                if action == "pass":
                    packages.add(package)
                if action == "skip":
                    empty.add(package)
                continue
            key = (package, test)
            if action == "run":
                require(key not in runs, f"Duplicate case {key}")
                runs.add(key)
            if action == "pass":
                require(key in runs and key not in passed, f"Unexpected result {key}")
                passed.add(key)
            require(action != "skip", f"Unexpected skip {key}")
    process.check_returncode()
    require(passed and passed == runs and all(pkg in packages for pkg, _ in runs),
            f"Missing terminal results for {name}")
    require(expected <= passed, f"Missing required {name} tests: {sorted(expected - passed)}")
    print(f"{name}: {len(passed)} named passes, {len(empty)} packages without tests")
    return ([dict(suite=name, package=p, name=t, status="pass") for p, t in sorted(passed)],
            dict(command=command, packages=sorted(packages), without_tests=sorted(empty),
                 goflags=env.get("GOFLAGS", "")))


def record_tests(mode, stage):
    root = output("go", "list", "-m")
    required = {(root + "/dev/generator", "TestProjectUsesOnlyCommittedProductFiles"),
                (root + "/dev/generator", "TestCheckBoundariesIncludesTestImports"),
                (root + "/dev/generator", "TestRepositoryImportBoundaries"),
                (root + "/dev/repo", "TestRepositoryCLI/inventory"),
                (root + "/dev/repo", "TestRepositoryCLI/context"),
                (root + "/dev/repo", "TestRepositoryCLI/embeddedPrivateAsset")}
    if mode == "template":
        for path, names in service_tests().items():
            require(Path(path).is_file(), f"Missing editable service file {path}")
            required.update((root + "/" + str(Path(path).parent), name) for name in names)
    require(stage in ("plain", "source", "service"), "Unknown test stage")
    suites = {"race": (["-race", "./..."], required)} if stage == "source" else {
        "ordinary": (["./..."], required)}
    if mode == "template" and stage != "plain":
        names = Path("dev/policy/contract-tests.txt").read_text().splitlines()
        require(bool(names), "No contract tests required")
        suites["contract" if stage == "source" else "process"] = (["-tags", "foundation", "./tests/contract"], {
            (root + "/tests/contract", name) for name in names})
    if mode == "template" and stage == "source":
        suites["adoption"] = (["-tags", "foundation", "./tests/adoption"],
                              {(root + "/tests/adoption", "TestAdopt")})
    data = {"tests": [], "suites": {}}
    for name, (args, required) in suites.items():
        cases, meta = suite(name, args, required)
        data["tests"].extend(cases)
        data["suites"][name] = meta
    write(Path(ENV["REPO_SCRATCH"], stage + ".json"), data)


def finish(folder):
    inputs = json.loads((folder / "inputs.json").read_bytes())
    require(inputs == revision(inputs["action"], inputs["base"]),
            "Checkout or verification context changed during the run")
    scratch = Path(ENV["REPO_SCRATCH"])
    phases = (scratch / "phases").read_text().splitlines()
    expected = ["plain", "source", "contracts"]
    if inputs["mode"] == "template":
        expected.append("product")
    expected.extend(["security", "images"])
    require(phases == expected, "Incomplete verification plan")
    checks = dict(tested=inputs["tested"], attempt=inputs["attempt"], run_id=inputs["run_id"],
                  status="pass", phases=phases, tests=[], suites={}, plan=digest(folder / "plan.json"))
    for name in ("plain", "source"):
        data = json.loads((scratch / (name + ".json")).read_bytes())
        checks["tests"].extend(data["tests"])
        checks["suites"].update(data["suites"])
    plan = json.loads((folder / "plan.json").read_bytes())
    refs = json.loads((folder / "refs.json").read_bytes())
    ids = [t["id"] for t in plan["targets"]]
    require(ids and len(ids) == len(set(ids)) and set(ids) == refs.keys(), "Missing or duplicate image")
    for target in ids:
        path = folder / "images" / target
        image = json.loads((path / "image.json").read_bytes())
        smoke = json.loads((path / "smoke.json").read_bytes())
        require(image["id"] == target == smoke["id"] and smoke["exit"] == 0
                and digest(Path("out/linux", target, "app")) == image["binary_sha256"]
                and image["revision"] == inputs["tested"]
                and image["repository"] + "@" + image["manifest"] == refs[target] == smoke["ref"],
                f"Stale image receipt for {target}")
        for report in ("security.json", "inventory.syft.json", "sbom.spdx.json", "provenance.json"):
            require(json.loads((path / report).read_bytes()), f"Empty {report} for {target}")
    for name in ("compatibility", "security", "tools", "product"):
        if name == "product" and name not in phases:
            continue
        require(json.loads((folder / (name + ".json")).read_bytes()), f"Missing {name} evidence")
    write(folder / "checks.json", checks)


def main(cmd, *args):
    if cmd == "check-export":
        files = json.loads(Path(args[0], ".foundation-files.json").read_bytes())["files"]
        require(not any(PROSE.fullmatch(path.encode()) for path in files),
                "A documentation shortcut now overlaps the product inventory")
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
    elif cmd == "tools":
        if args:
            write(Path(args[0], "tools.json"), tools())
        else:
            print(json.dumps(tools()["tools"], indent=2))
    elif cmd == "test":
        record_tests(*args)
    elif cmd == "finish":
        finish(Path(args[0]))
    elif cmd == "single":
        targets = json.loads(output("go", "run", "./dev/repo", "list", "--json"))["targets"]
        require(len(targets) == 1, "Select a service or service/command")
        print(targets[0]["id"])
    else:
        raise SystemExit("Unknown verification command")


if __name__ == "__main__":
    main(*sys.argv[1:])
