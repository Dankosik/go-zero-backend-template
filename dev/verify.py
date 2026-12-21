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


def unique(pairs):
    result = dict(pairs)
    if len(pairs) != len(result):
        raise ValueError("duplicate JSON key")
    return result


def valid_peers(target, targets):
    peers = target["peers"]
    return (isinstance(peers, list) and (not peers or target["kind"] == "api")
            and all(isinstance(p, str) and p in targets and targets[p]["kind"] == "rpc" for p in peers)
            and peers == sorted(set(peers)))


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
        elif event == "workflow_dispatch":
            base = payload["inputs"]["base"]
        else:
            raise SystemExit("Unsupported GitHub event")
    if action not in ("security", "images"):
        if base is None:
            require(not parents and action == "bootstrap",
                    "Bootstrap requires a genuine root commit. Supply the previous revision.")
        else:
            require(commit(base) != tested, "Refusing to compare the revision with itself")
            subprocess.run(["git", "merge-base", "--is-ancestor", base, tested], check=True)
    require(not output("git", "status", "--porcelain", "--untracked-files=all"),
            "Verification requires a clean checkout, including untracked files")
    return dict(schema=1, action=action, event=event, tested=tested,
                tree=output("git", "rev-parse", "HEAD^{tree}"), base=base, head=head,
                repository=ENV.get("GITHUB_REPOSITORY", "local"),
                repository_id=ENV.get("GITHUB_REPOSITORY_ID"),
                run_id=ENV.get("GITHUB_RUN_ID", "local"), attempt=int(ENV.get("GITHUB_RUN_ATTEMPT", 1)),
                workflow=ENV.get("GITHUB_WORKFLOW_REF"), workflow_sha=ENV.get("GITHUB_WORKFLOW_SHA"),
                ref=ENV.get("GITHUB_REF"))


def active_packages(files, *, smoke=False):
    if not files:
        return []
    flags = ["-tags=smoke"] if smoke else []
    template = "".join("{{range ." + field + "}}{{$.Dir}}/{{.}}{{\"\\n\"}}{{end}}"
                       for field in ("GoFiles", "TestGoFiles", "XTestGoFiles"))

    def active(changed, env):
        dirs = sorted({"./" + str(Path(path).parent) for path in changed})
        included = subprocess.check_output(["go", "list", "-mod=readonly", *flags, "-f", template, *dirs],
                                           env=env, text=True)
        missing = changed - {os.path.relpath(Path(f).resolve(strict=True)) for f in included.splitlines() if f}
        require(not missing, f"Changed Go files are inactive: {sorted(missing)}")
        return dirs

    packages = active(files, ENV)
    if smoke:
        probes = {p for p in files if not p.startswith("dev/internal/probe/")}
        if probes:
            active(probes, ENV | dict(GOOS="linux", GOARCH="amd64", GOAMD64="v1", CGO_ENABLED="0"))
    return packages


def active_handwritten(files):
    dirs = {str(Path(path).parent) for path in service_tests()}
    dirs.update(("internal/platform/local", "internal/platform/web", "internal/platform/peer", "dev/repo"))
    active_packages({p for p in files if str(Path(p).parent) in dirs})


def active_sources(folder):
    inputs = json.loads((folder / "inputs.json").read_bytes())
    revisions = [inputs["tested"]] if not inputs["base"] else [inputs["base"], inputs["tested"]]
    changed = subprocess.check_output([
        "git", "diff-tree", "--root", "--no-commit-id", "-r", "--no-renames", "--diff-filter=AMT",
        "--name-only", "-z", *revisions, "--", "*.go"])
    files = {os.fsdecode(p) for p in changed.split(b"\0") if p}
    active_handwritten(files)
    active_packages({p for p in files if re.search(r"^(?:dev/)?internal/probe/|(?:^|/)services/[^/]+/smoke/", p)},
                    smoke=True)


def locked_tools():
    pins = tomllib.loads(Path("mise.toml").read_text())["tools"]
    locked = tomllib.loads(Path("mise.lock").read_text())["tools"]
    expected = {"go", "just", "protoc", "buf", "golangci-lint", "actionlint", "shellcheck", "zizmor",
                "gitleaks", "osv-scanner", "syft", "grype", "jq", "lychee"}
    require(pins.keys() == locked.keys() == expected, "Unexpected tool set in mise.toml or mise.lock")
    platforms = ("linux-x64", "macos-arm64")
    for name, version in pins.items():
        entry, = locked[name]
        require(entry["version"] == version, f"mise.lock does not pin {name}")
        for platform in platforms:
            record = entry.get("platforms." + platform, {})
            require(record.get("url", "").startswith("https://") and
                    record.get("url_api", "https://").startswith("https://") and
                    re.fullmatch(r"sha256:[0-9a-f]{64}|sha512:[0-9a-f]{128}", record.get("checksum", "")),
                    f"Unverified installation source for {name} on {platform}")
    output("mise", "lock", "--check", "--platform", ",".join(platforms))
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
    if Path("deploy/nats").is_dir():
        commands.extend([
            ("nats-server", "github.com/nats-io/nats-server/v2", "github.com/nats-io/nats-server/v2", "v2.15.4"),
            ("nats", "github.com/nats-io/natscli/nats", "github.com/nats-io/natscli", "v0.5.2"),
        ])
    for name, pkg, module, version in commands:
        exe = Path(".tools/bin", name)
        require(exe.is_file() and exe.samefile(shutil.which(name) or "."),
                f"Missing project tool {name}, check dev/tools.sh")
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
    outputs = {}
    pkg_outputs = {}
    with events.open() as log:
        for line in log:
            require(line.endswith("\n"), f"Truncated test output for {name}")
            event = json.loads(line)
            action = event["Action"]
            package, test = event.get("Package") or event.get("ImportPath"), event.get("Test")
            if action in ("output", "build-output") and event.get("Output"):
                if test:
                    outputs.setdefault((package, test), []).append(event["Output"])
                elif package:
                    pkg_outputs.setdefault(package, []).append(event["Output"])
            if action in ("fail", "build-fail"):
                detail = outputs.get((package, test)) if test else pkg_outputs.get(package)
                if detail:
                    excerpt = "".join(detail[-120:]).rstrip()
                    print(excerpt, file=sys.stderr, flush=True)
                    if ENV.get("GITHUB_STEP_SUMMARY"):
                        with open(ENV["GITHUB_STEP_SUMMARY"], "a") as summary:
                            print(f"\n### Failure in `{name}` (`{package or ''} {test or ''}`)\n```text\n{excerpt}\n```\n",
                                  file=summary)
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
    require(not opened and (passed or (empty and not packages))
            and passed == runs and all(pkg in packages for pkg, _ in runs),
            f"Missing terminal results for {name}")
    require(expected <= passed, f"Missing required {name} tests: {sorted(expected - passed)}")
    print(f"{name}: named passes={len(passed)}, packages passed={len(packages)}, packages without tests={len(empty)} "
          f"({time.monotonic() - started:.1f}s)", flush=True)
    return ([dict(suite=name, package=p, name=t, status="pass") for p, t in sorted(passed)],
            dict(command=command, packages=sorted(packages), without_tests=sorted(empty),
                 goflags=env.get("GOFLAGS", "")))


def contract_tests(root):
    return {(root + "/" + package, name) for package, name in
            (line.split() for line in named_tests("contract"))}


def contract_suite(root):
    expected = contract_tests(root)
    packages = sorted({"." + package.removeprefix(root) for package, _ in expected})
    return ["-tags", "foundation", *packages], expected


def probe_suite(root):
    names = ("TestSendRequest", "TestSendThroughRecovery", "TestSendCancellation",
             "TestLocalOperationDuringPeerOutage", "TestOptionalPeerRecovery")
    return ["-tags", "smoke", "./internal/probe"], {(root + "/internal/probe", name) for name in names}


def service_tests():
    policy = json.loads(Path("dev/policy/service-tests.json").read_bytes())
    require(policy and any(policy.values()), "Missing service test policy")
    for path, names in policy.items():
        require(path.endswith(".go") and Path(path).is_file() and isinstance(names, list)
                and all(isinstance(name, str) and name.startswith("Test") for name in names),
                f"Check service source and required tests for {path}")
    return policy


def required_tests(root, packages=("./...",)):
    cases = {
        "dev/internal/profile": ("TestOneShotWorkerCase",),
        "dev/repo": (
            "TestImportBoundaries", "TestCheckBoundariesIncludesTestImports",
            "TestRepositoryCLI/inventory", "TestRepositoryCLI/context", "TestRepositoryCLI/embeddedPrivateAsset",
            "TestRepositoryCLI/primaryWorkerCase", "TestRepositoryCLI/transitiveCacheImport",
            "TestRepositoryCLI/commandDependencies", "TestRepositoryCLI/namedPeers",
        ),
        "dev/migrate": ("TestMigrationInput", "TestMigrationVersions"),
        "internal/platform/local": ("TestOperationContext",),
        "internal/platform/postgres": (
            "TestNewPoolUsesOnlyTheConfiguredApplicationSession", "TestNewMigrationPoolRequiresOneMigratorSession",
            "TestConstructorsRequireTheSelectedOwnerAndRole", "TestConstructorsRequireLiveBoundedContext",
            "TestConstructorsRejectInvalidTargets", "TestConstructorsRejectInvalidFiles",
            "TestConstructorsRejectAmbientPostgresSettings", "TestAcquireSkipsPoolWithoutBudget",
            "TestCommitOutcome", "TestCommitDeadlineAfterDispatch", "TestCanceledCommitAndBoundedRollback",
        ),
        "tests/adoption/invitations/internal/app": (
            "TestServerRequiresEnoughTimeToWrite", "TestRunValidatesBeforeOpeningPostgres",
        ),
        "tests/adoption/invitations/internal/svc": (
            "TestCreateRequiresCommitAndResponseTimeBeforeAcquire", "TestMissingScopeRefusesBothOperations",
        ),
        "internal/platform/redis": (
            "TestNewClientPinsAddressCredentialsAndTrust", "TestNewClientBoundsEachPoolIndependently",
            "TestNewClientUsesOneBoundedAttempt", "TestNewClientRejectsInvalidTargets",
            "TestNewClientRequiresExternalCAAndSingleLinePassword",
        ),
    }
    for path, names in service_tests().items():
        directory = str(Path(path).parent)
        cases[directory] = (*cases.get(directory, ()), *names)
    return {(f"{root}/{directory}", name) for directory, names in cases.items()
            if "./..." in packages or f"./{directory}" in packages
            for name in names}


def named_tests(suite):
    names = Path(f"dev/policy/{suite}-tests.txt").read_text().splitlines()
    require(names and len(names) == len(set(names)) and all(
        re.fullmatch(r"(?:tests|internal|dev)(?:/[\w-]+)+ Test\w+(?:/[\w.()-]+)*", line)
        for line in names), f"Invalid {suite} test policy")
    return names


def messaging_tests(shard=None):
    names = named_tests("messaging")
    if not shard:
        return names
    integration_pkgs = {"tests/adoption", "tests/integration"}
    if shard == "integration":
        selected = [line for line in names if line.split()[0] in integration_pkgs]
    elif shard == "core":
        selected = [line for line in names if line.split()[0] not in integration_pkgs]
    else:
        raise SystemExit(f"Unknown messaging shard {shard!r}")
    require(selected, f"Empty messaging shard {shard!r}")
    return selected


def record_tests(stage, shard=None):
    require(shard is None or stage == "messaging", "Only Messaging has shards")
    root = output("go", "list", "-m")
    if stage in ("data", "messaging"):
        if stage == "data":
            names = Path("dev/policy/data-tests.txt").read_text().splitlines()
            require(names and len(names) == len(set(names)), "Invalid data test policy")
            required = [("tests/integration", name) for name in names]
        else:
            names = messaging_tests(shard)
            required = [line.split() for line in names]
        packages = sorted({"./" + package for package, _ in required})
        flags = ["-p=1"] if stage == "messaging" else []
        cases, meta = suite(stage, ["-tags", stage, "-timeout", "15m", *flags, *packages],
                            {(root + "/" + package, name) for package, name in required})
        meta["required"] = names
        write(Path(ENV["REPO_SCRATCH"], stage + ".json"), dict(tests=cases, suites={stage: meta}))
        return
    require(stage in ("plain", "source", "foundation"), "Unknown test stage")
    required = required_tests(root)
    if stage == "plain":
        suites = {"ordinary": (["./..."], required)}
    else:
        suites = {"race": (["-race", "./..."], required), "probe": probe_suite(root)}
        contracts = contract_suite(root)
        if stage == "source":
            suites["process"] = contracts
        suites["contract"] = contracts
    data = {"tests": [], "suites": {}}
    for name, (args, required) in suites.items():
        cases, meta = suite(name, args, required)
        if name == "process":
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
    checks = dict(tested=inputs["tested"], tree=inputs["tree"], base=inputs["base"],
                  attempt=inputs["attempt"], run_id=inputs["run_id"],
                  status="pass", phases=phases, tests=[], suites={}, plan=digest(folder / "plan.json"))
    for name in ("plain", "source", "data", "messaging"):
        data = json.loads((scratch / (name + ".json")).read_bytes())
        checks["tests"].extend(data["tests"])
        checks["suites"].update(data["suites"])
    write(folder / "checks.json", checks)


def main(cmd, *args):
    if cmd == "active-sources":
        active_sources(Path(args[0]))
    elif cmd == "inputs":
        write(Path(args[0], "inputs.json"), revision(args[1], args[2] or None))
    elif cmd == "tool-path":
        pins = locked_tools()
        require(set(args) <= pins.keys(), "Unknown tool selection")
        paths = output("mise", "bin-paths", *args).splitlines()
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
    ENV["GIT_NO_REPLACE_OBJECTS"] = "1"
    main(*sys.argv[1:])
