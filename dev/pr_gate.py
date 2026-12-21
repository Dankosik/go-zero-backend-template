"""Composable, fast PR verification gate shared by template and product repositories."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time

DEV_DIR = str(Path(__file__).resolve().parent)
if DEV_DIR not in sys.path:
    sys.path.insert(0, DEV_DIR)

import contracts
import security
import verify

ENV = os.environ
CHECK_ORDER = (
    "secrets",
    "docs",
    "policy",
    "workflows",
    "python_checks",
    "go",
    "contracts",
    "migrations",
    "process_contracts",
    "docker",
)
GO_CHECKS = {"python_checks", "go", "contracts", "migrations", "process_contracts", "docker"}
BUILD_TAG_LINE = re.compile(r"^//go:build\s+(.+)$")


def run_cmd(*args, env=None, capture=False, check=True):
    merged = ENV.copy()
    if env:
        merged.update(env)
    return subprocess.run(
        args,
        env=merged,
        text=True,
        capture_output=capture,
        check=check,
    )


def git_bytes(*args):
    return subprocess.check_output(["git", "--no-replace-objects", *args])


def git_text(*args):
    return git_bytes(*args).decode()


def summary_append(text):
    path = ENV.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as stream:
            stream.write(text)


def output_write(values):
    path = ENV.get("GITHUB_OUTPUT")
    if not path:
        return
    with open(path, "a", encoding="utf-8") as stream:
        for key, value in values.items():
            if isinstance(value, bool):
                encoded = "true" if value else "false"
            else:
                encoded = str(value)
            stream.write(f"{key}={encoded}\n")


def load_event_payload():
    path = ENV.get("GITHUB_EVENT_PATH")
    if not path or not Path(path).is_file():
        return {}
    return json.loads(Path(path).read_bytes())


def diff_entries(base, tested, allow_dirty=False):
    if allow_dirty:
        raw = git_bytes("diff", "--raw", "--no-abbrev", "--no-renames", "-z", base, "--")
        entries = parse_raw_diff(raw)
        untracked = git_bytes("ls-files", "--others", "--exclude-standard", "-z")
        for item in untracked.split(b"\0"):
            if item:
                entries.append(("A", os.fsdecode(item)))
        return entries
    raw = git_bytes("diff", "--raw", "--no-abbrev", "--no-renames", "-z", base, tested, "--")
    return parse_raw_diff(raw)


def parse_raw_diff(raw):
    if not raw:
        return []
    fields = raw.split(b"\0")
    verify.require(fields.pop() == b"" and len(fields) % 2 == 0, "Invalid Git diff")
    entries = []
    for header, filename in zip(fields[::2], fields[1::2], strict=True):
        parts = header.split()
        status = parts[4].decode("ascii")[:1]
        entries.append((status, os.fsdecode(filename)))
    return entries


def classify_changes(mode, entries, has_migrations_tool=True):
    selected = {"secrets"}
    go_mod = False
    go_full_tests = False
    lint_all = False
    changed_go = set()
    docker_targets = set()
    compatibility_tests = False
    mise_changed = False

    for status, path in entries:
        required = set()
        is_md = path.endswith(".md")
        if is_md:
            required.add("docs")
        if path == str(security.POLICY):
            required.add("policy")
        if mode == "template" and path == "dev/policy/contract-tests.txt":
            required.add("process_contracts")
        if path in {"mise.toml", "mise.lock"}:
            mise_changed = True
        if (
            path.startswith(".github/")
            or path in {"justfile", "mise.toml", "mise.lock"}
            or (path.startswith("dev/") and path.endswith((".sh", ".just")))
        ):
            required.add("workflows")
        if mode == "template" and (
            (path.startswith("dev/") and path.endswith(".py"))
            or path.startswith("tests/verification/")
            or (path.startswith("tests/compatibility/") and path.endswith(".py"))
        ):
            required.add("python_checks")
        if path in {"go.mod", "go.sum", "dev/tools/go.mod", "dev/tools/go.sum", "mise.toml", "mise.lock"}:
            go_mod = True
            required.add("go")
            go_full_tests = True
        if path in {"dev/pr_gate.py", "dev/verify.py", ".golangci.yml", "dev/policy/mode"}:
            required.add("go")
            go_full_tests = True
            if path == ".golangci.yml":
                lint_all = True
        if path.endswith(".go"):
            required.add("go")
            changed_go.add((status, path))
            if status == "D":
                go_full_tests = True
        if re.fullmatch(r"services/[^/]+/service\.profile", path):
            required.update(("go", "contracts"))
            if mode == "template":
                required.add("process_contracts")
        if not is_md and (
            path.startswith(("api/", "dev/templates/", "dev/generator/", "tests/compatibility/"))
            or path in {"buf.yaml", "dev/contracts.py"}
        ):
            required.add("contracts")
            if path.startswith("tests/compatibility/") or path == "dev/contracts.py":
                compatibility_tests = True
        is_migration = bool(
            re.search(r"/migrations/[^/]+\.sql$", path)
            or re.fullmatch(r"services/[^/]+/(?:postgres\.json|verify\.sql)", path)
            or path == "dev/migrations.py"
            or path.startswith("dev/migrate/")
        )
        if has_migrations_tool and not is_md and is_migration:
            required.add("migrations")

        if path in {"deploy/postgres.sql", "deploy/valkey.conf"}:
            required.add("go")
            go_full_tests = True
            if mode == "product":
                required.add("docker")
                docker_targets.add("*")

        smoke_or_cfg = re.fullmatch(
            r"services/([a-z][a-z0-9]*)/(?:etc/([a-z0-9-]+)\.yaml|smoke/([a-z0-9-]+)/.+)",
            path,
        )
        if not is_md and smoke_or_cfg:
            required.add("docker")
            docker_targets.add(f"{smoke_or_cfg[1]}/{smoke_or_cfg[2] or smoke_or_cfg[3]}")
        elif not is_md and (
            path
            in {
                "build/Dockerfile",
                "build/docker-bake.hcl",
                "build/images.lock.json",
                ".dockerignore",
                "deploy/compose.yaml",
                "dev/images.sh",
                "dev/smoke.sh",
            }
            or path.startswith(("internal/probe/", "dev/internal/probe/"))
        ):
            required.add("docker")
            docker_targets.add("*")

        if (
            mode == "template"
            and not is_md
            and not smoke_or_cfg
            and not is_migration
            and (
                path.startswith(
                    (
                        "services/",
                        "api/",
                        "internal/gen/",
                        "internal/platform/web/",
                        "internal/platform/peer/",
                        "internal/platform/local/",
                        "tests/contract/",
                    )
                )
                or path in {"go.mod", "go.sum"}
            )
        ):
            required.add("process_contracts")
        if not required:
            required.add("go")
            go_full_tests = True
        selected.update(required)

    if not entries:
        selected.add("go")
        go_full_tests = True

    flags = {name: name in selected for name in CHECK_ORDER}
    checks = [name for name in CHECK_ORDER if flags[name]]
    mise_tools = select_mise_tools(flags, go_mod)
    return dict(
        checks=checks,
        flags=flags,
        go_mod=go_mod,
        go_full_tests=go_full_tests,
        lint_all=lint_all,
        changed_go=sorted(changed_go),
        docker_targets=sorted(docker_targets),
        compatibility_tests=compatibility_tests,
        mise_changed=mise_changed,
        mise_tools=mise_tools,
        needs_go_cache=bool(selected & GO_CHECKS),
        needs_tools_cache=flags["contracts"] or flags["migrations"],
        needs_docker_cache=flags["docker"],
    )


def select_mise_tools(flags, go_mod):
    tools = ["gitleaks", "jq"]
    if flags["docs"]:
        tools.append("lychee")
    if any(flags[name] for name in GO_CHECKS):
        tools.append("go")
    if flags["go"]:
        tools.append("golangci-lint")
    if go_mod:
        tools.append("osv-scanner")
    if flags["contracts"]:
        tools.extend(("just", "protoc", "buf"))
    if flags["workflows"]:
        tools.extend(("actionlint", "shellcheck", "zizmor", "just"))
    unique = list(dict.fromkeys(tools))
    return "--locked " + " ".join(unique)


def detect_build_tags(path):
    file = Path(path)
    if not file.is_file():
        return set()
    tags = set()
    with file.open("r", encoding="utf-8", errors="ignore") as stream:
        for _ in range(15):
            line = stream.readline()
            if not line or line.startswith("package "):
                break
            match = BUILD_TAG_LINE.match(line.strip())
            if match:
                expr = match.group(1)
                for tag in ("foundation", "smoke", "data", "messaging"):
                    if re.search(rf"(?<![!\w]){tag}(?!\w)", expr):
                        tags.add(tag)
    return tags


def resolve_go_scope(changed_go, go_full_tests):
    module_path = verify.output("go", "list", "-m")
    raw = verify.output(
        "go",
        "list",
        "-mod=readonly",
        "-f",
        '{{.ImportPath}}\t{{join .Imports " "}}\t{{join .TestImports " "}}\t{{join .XTestImports " "}}',
        "./...",
    )
    all_pkgs = set()
    rev_deps = {}
    for line in raw.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        pkg = parts[0]
        all_pkgs.add(pkg)
        deps = set()
        for field in parts[1:]:
            deps.update(field.split())
        for dep in deps:
            if dep == module_path or dep.startswith(module_path + "/"):
                rev_deps.setdefault(dep, set()).add(pkg)

    plain_dirs = set()
    tagged_dirs = {tag: set() for tag in ("foundation", "smoke", "data", "messaging")}
    smoke_files = set()
    notes_lint = False
    for status, path in changed_go:
        if path.startswith("tests/adoption/testdata/notes/"):
            notes_lint = True
            continue
        if status == "D":
            continue
        parent = str(Path(path).parent)
        rel_dir = "." if parent == "." else "./" + parent
        tags = detect_build_tags(path)
        if not tags and path.startswith("tests/adoption/testdata/messaging/"):
            tags.add("messaging")
        if "smoke" in tags:
            tagged_dirs["smoke"].add(rel_dir)
            smoke_files.add(path)
        for tag in ("foundation", "data", "messaging"):
            if tag in tags:
                tagged_dirs[tag].add(rel_dir)
        if not tags:
            plain_dirs.add(rel_dir)

    if go_full_tests:
        test_pkgs = ["./..."]
    else:
        seeds = set()
        for rel_dir in plain_dirs:
            import_path = module_path if rel_dir == "." else module_path + "/" + rel_dir.removeprefix("./")
            if import_path in all_pkgs:
                seeds.add(import_path)
        affected = set(seeds)
        queue = list(seeds)
        while queue:
            current = queue.pop()
            for importer in rev_deps.get(current, ()):
                if importer not in affected:
                    affected.add(importer)
                    queue.append(importer)
        if len(affected) > max(1, len(all_pkgs) // 2):
            test_pkgs = ["./..."]
        else:
            test_pkgs = sorted(
                "." if p == module_path else "./" + p.removeprefix(module_path + "/")
                for p in affected
            )

    return dict(
        module_path=module_path,
        notes_lint=notes_lint,
        plain_lint_pkgs=sorted(plain_dirs),
        tagged_lint_pkgs={tag: sorted(dirs) for tag, dirs in tagged_dirs.items() if dirs},
        smoke_files=sorted(smoke_files),
        test_pkgs=test_pkgs,
    )


def build_plan(base_arg=None, allow_dirty=False):
    if base_arg:
        base_sha = verify.commit(verify.output("git", "rev-parse", "--verify", "--end-of-options", base_arg + "^{commit}"))
        if allow_dirty:
            tested = verify.commit(verify.output("git", "rev-parse", "HEAD"))
            inputs = dict(
                schema=1,
                mode=verify.repository_mode(),
                action="local-fast",
                event="local",
                tested=tested,
                tree=verify.output("git", "rev-parse", "HEAD^{tree}"),
                base=base_sha,
                head=None,
                repository="local",
                run_id="local",
                attempt=1,
            )
        else:
            inputs = verify.revision("change", base_sha)
        is_draft = False
    else:
        inputs = verify.revision("hosted")
        payload = load_event_payload()
        is_draft = inputs["event"] == "pull_request" and bool(payload.get("pull_request", {}).get("draft"))

    if is_draft:
        selection = dict(
            checks=["secrets"],
            flags={name: (name == "secrets") for name in CHECK_ORDER},
            go_mod=False,
            go_full_tests=False,
            lint_all=False,
            changed_go=[],
            docker_targets=[],
            compatibility_tests=False,
            mise_changed=False,
            mise_tools="--locked gitleaks jq",
            needs_go_cache=False,
            needs_tools_cache=False,
            needs_docker_cache=False,
        )
    else:
        entries = diff_entries(inputs["base"], inputs["tested"], allow_dirty=allow_dirty)
        selection = classify_changes(
            inputs["mode"],
            entries,
            has_migrations_tool=Path("dev/migrations.py").is_file(),
        )
    return dict(inputs=inputs, draft=is_draft, allow_dirty=allow_dirty, **selection)


def timed(label, fn):
    start = time.monotonic()
    print(f"Start {label}", flush=True)
    fn()
    elapsed = time.monotonic() - start
    print(f"Finished {label} in {elapsed:.1f}s", flush=True)
    return elapsed


def prepend_tool_paths(mise_tools):
    names = [tok for tok in mise_tools.split() if tok != "--locked"]
    paths = [str(Path(".tools/bin").resolve())]
    if names and shutil.which("mise"):
        resolved = verify.output("mise", "bin-paths", *names).splitlines()
        paths.extend(p for p in resolved if p)
    ENV["PATH"] = os.pathsep.join(paths) + os.pathsep + ENV.get("PATH", "")


def run_secrets(plan, scratch):
    if plan["allow_dirty"]:
        with tempfile.TemporaryDirectory(dir=scratch) as temp:
            cfg = Path(temp, "config.toml")
            cfg.write_text("[extend]\nuseDefault=true\n")
            ign = Path(temp, ".gitleaksignore")
            ign.touch()
            run_cmd(
                "gitleaks",
                "dir",
                "--no-banner",
                "--redact",
                "--ignore-gitleaks-allow",
                "--config",
                str(cfg),
                "--gitleaks-ignore-path",
                str(ign),
                ".",
            )
        return
    report = scratch / "report"
    report.mkdir(exist_ok=True)
    inputs_file = report / "inputs.json"
    if not inputs_file.exists():
        verify.write(inputs_file, plan["inputs"])
    run_cmd(sys.executable, "-IB", "dev/security.py", "checkout", str(report))


def run_docs(plan, scratch):
    base = plan["inputs"]["base"]
    if base:
        diff_args = ["git", "diff", "--check", base, "--", "*.md"] if plan["allow_dirty"] else [
            "git", "diff", "--check", base, "HEAD", "--", "*.md"
        ]
        run_cmd(*diff_args)
    bin_path = shutil.which("lychee")
    verify.require(bool(bin_path), "lychee not found on PATH; run mise install --locked lychee")
    tracked = [
        os.fsdecode(p)
        for p in git_bytes("ls-files", "-z", "*.md", ":!dev/templates/*").split(b"\0")
        if p and Path(os.fsdecode(p)).is_file()
    ]
    if tracked:
        run_cmd(bin_path, "--offline", "--include-fragments", "--no-progress", "--", *tracked)
    if plan["inputs"]["mode"] == "template" and Path("dev/templates/product.md").is_file():
        links = scratch / "links"
        links.mkdir(exist_ok=True)
        archive = subprocess.Popen(
            ["git", "archive", "HEAD", "build", "deploy", "docs", "dev"],
            stdout=subprocess.PIPE,
        )
        subprocess.run(["tar", "-xf", "-", "-C", str(links)], stdin=archive.stdout, check=True)
        archive.stdout.close()
        verify.require(archive.wait() == 0, "git archive failed for product guide check")
        shutil.copyfile("dev/templates/product.md", links / "README.md")
        shutil.copyfile("dev/templates/product-security.md", links / "SECURITY.md")
        run_cmd(
            bin_path,
            "--offline",
            "--include-fragments",
            "--no-progress",
            str(links / "README.md"),
            str(links / "SECURITY.md"),
        )


def run_policy():
    policy = security.POLICY
    verify.require(policy.is_file() and not policy.is_symlink(), f"Expected a regular {policy}")
    security.exceptions(policy.read_bytes())


def run_workflows(plan):
    run_cmd("actionlint")
    run_cmd("zizmor", "--offline", "--min-severity", "medium", ".github/workflows")
    scripts = sorted(str(p) for p in Path("dev").glob("*.sh"))
    if scripts:
        run_cmd("shellcheck", *scripts)
    run_cmd("just", "--fmt", "--unstable", "--check")
    if plan["mise_changed"]:
        verify.locked_tools()


def run_python_checks():
    for script in (
        "tests/verification/test_pr_gate.py",
        "tests/verification/test_smoke.py",
        "tests/verification/test_profiles.py",
        "tests/compatibility/test_checks.py",
    ):
        if Path(script).is_file():
            run_cmd(sys.executable, "-IB", script)


def run_go(plan, scratch):
    unformatted = verify.output("gofmt", "-l", ".")
    verify.require(not unformatted, f"Run just fmt to format:\n{unformatted}")
    if plan["go_mod"]:
        run_cmd("go", "mod", "tidy", "-diff")
        run_cmd("go", "mod", "verify")
        run_cmd("go", "-C", "dev/tools", "mod", "tidy", "-diff")
        run_cmd("go", "-C", "dev/tools", "mod", "verify")

    run_cmd("go", "build", "-mod=readonly", "./...")
    if list(Path("services").glob("*/service.profile")):
        listed = run_cmd("go", "run", "./dev/repo", "list", "--json", capture=True).stdout
        targets = json.loads(listed).get("targets", [])
        verify.require(bool(targets), "Expected at least one discovered service target")
    run_cmd(
        "go",
        "test",
        "-mod=readonly",
        "-count=1",
        "-run",
        "^TestRepositoryImportBoundaries$",
        "./dev/generator",
    )

    scope = resolve_go_scope(plan["changed_go"], plan["go_full_tests"])
    if scope["smoke_files"]:
        verify.active_packages(set(scope["smoke_files"]), smoke=True)
    if plan.get("lint_all"):
        run_cmd("golangci-lint", "run", "--timeout=6m", "./...")
    elif scope["plain_lint_pkgs"]:
        run_cmd("golangci-lint", "run", "--timeout=6m", *scope["plain_lint_pkgs"])
    for tag, dirs in scope["tagged_lint_pkgs"].items():
        run_cmd("golangci-lint", "run", "--timeout=6m", f"--build-tags={tag}", *dirs)

    if scope["notes_lint"]:
        ensure_generator_tools("--api")
        ENV["REPO_SCRATCH"] = str(scratch)
        verify.suite("notes-lint", ["-tags=data", "-run", "^TestNotesFixtureLint$", "./tests/integration"],
                     {(scope["module_path"] + "/tests/integration", "TestNotesFixtureLint")})

    if scope["test_pkgs"]:
        ENV["REPO_SCRATCH"] = str(scratch)
        print("Testing packages: " + " ".join(scope["test_pkgs"]), flush=True)
        expected = verify.service_cases(plan["inputs"]["mode"], scope["module_path"], scope["test_pkgs"])
        verify.suite("race", ["-race", *scope["test_pkgs"]], expected)

    if plan["go_mod"] and not plan["allow_dirty"]:
        report = scratch / "lockfiles"
        report.mkdir(exist_ok=True)
        ENV["REPO_SCRATCH"] = str(scratch)
        run_cmd(sys.executable, "-IB", "dev/security.py", "lockfiles", str(report))


def ensure_generator_tools(*options):
    check = run_cmd("go", "run", "./dev/generator", "verify-tools", *options, check=False)
    if check.returncode != 0:
        run_cmd("bash", "dev/tools.sh", "install", *options)


def run_contracts(plan, scratch):
    ensure_generator_tools()
    for module in ("api/proto", "api/events"):
        if Path(module).is_dir() and any(Path(module).rglob("*.proto")):
            run_cmd("buf", "lint", module)
    run_cmd("go", "run", "./dev/generator", "check")
    if not plan["allow_dirty"]:
        run_cmd("go", "run", "./dev/generator", "generate")
        dirty = verify.output("git", "status", "--porcelain", "--untracked-files=all")
        verify.require(not dirty, f"Generation changed the checkout:\n{dirty}")
        base = plan["inputs"]["base"]
        tested = plan["inputs"]["tested"]
        if base:
            old, new = contracts.snapshot(base), contracts.snapshot(tested)
            contracts.check_proto(
                contracts.contracts(old, "api/proto/", ".proto"),
                contracts.contracts(new, "api/proto/", ".proto"),
            )
            contracts.check_proto(
                contracts.contracts(old, "api/events/", ".proto"),
                contracts.contracts(new, "api/events/", ".proto"),
            )
            contracts.check_http(
                contracts.contracts(old, "api/http/", ".api"),
                contracts.contracts(new, "api/http/", ".api"),
            )
            contracts.retained("events", old, new)
            contracts.retained("jobs", old, new)
            if list(Path("services").glob("*/service.profile")):
                listed = json.loads(run_cmd("go", "run", "./dev/repo", "list", "--json", capture=True).stdout)
                contracts.check_targets(listed, old, new)
                contracts.check_sources(listed, new)
    if plan["inputs"]["mode"] == "template" and plan["compatibility_tests"]:
        run_cmd(sys.executable, "-IB", "tests/compatibility/test_contracts.py")
        run_cmd(sys.executable, "-IB", "tests/compatibility/test_release.py")


def run_migrations(plan):
    base = plan["inputs"]["base"] or ""
    run_cmd(sys.executable, "-IB", "dev/migrations.py", "check", base)


def run_process_contracts(plan, scratch):
    if plan["inputs"]["mode"] != "template":
        return
    ENV["REPO_SCRATCH"] = str(scratch)
    root = verify.output("go", "list", "-m")
    expected = verify.template().contract_tests(root)
    verify.suite("contract", ["-tags", "foundation", "./tests/contract"], expected)


def select_runtime_images(targets, requested):
    selected = set(requested)
    if not selected or "*" in selected or selected - targets.keys():
        return set(targets)
    consumers = {key for key, target in targets.items() if selected.intersection(target.get("peers") or [])}
    selected.update(consumers)
    for key in list(selected):
        selected.update(targets[key].get("peers") or [])
    return selected


def run_docker(plan, scratch):
    if not list(Path("services").glob("*/service.profile")):
        return
    ENV["REPO_SCRATCH"] = str(scratch)
    if os.uname().sysname == "Linux" and os.uname().machine == "x86_64":
        ENV["DOCKER_CONFIG"] = str(scratch / "docker")
        run_cmd("bash", "dev/tools.sh", "plugins")
    listed = json.loads(run_cmd("go", "run", "./dev/repo", "list", "--json", capture=True).stdout)
    targets = {t["id"]: t for t in listed["targets"]}
    selected = select_runtime_images(targets, plan["docker_targets"])
    listed["targets"] = [t for t in listed["targets"] if t["id"] in selected]
    images_dir = scratch / "images"
    images_dir.mkdir(exist_ok=True)
    verify.write(images_dir / "plan.json", listed)
    print("Selected runtime images: " + " ".join(sorted(selected)), flush=True)
    run_cmd("bash", "dev/images.sh", "runtime", str(images_dir))


def execute_plan(plan):
    ENV.update(GOTOOLCHAIN="local", GOWORK="off", GOENV="off", GOFLAGS="", GIT_NO_REPLACE_OBJECTS="1")
    prepend_tool_paths(plan["mise_tools"])
    checks = plan["checks"]
    summary_append(
        f"### PR Gate (`{', '.join(checks)}`)\n\n"
        f"* mode: `{plan['inputs']['mode']}` | draft: `{plan['draft']}`\n"
        f"* tested: `{plan['inputs']['tested']}` | base: `{plan['inputs']['base'] or '-'}`\n\n"
    )
    timings = []
    with tempfile.TemporaryDirectory(prefix="pr-gate.") as work:
        scratch = Path(work)
        runners = {
            "secrets": lambda: run_secrets(plan, scratch),
            "docs": lambda: run_docs(plan, scratch),
            "policy": run_policy,
            "workflows": lambda: run_workflows(plan),
            "python_checks": run_python_checks,
            "go": lambda: run_go(plan, scratch),
            "contracts": lambda: run_contracts(plan, scratch),
            "migrations": lambda: run_migrations(plan),
            "process_contracts": lambda: run_process_contracts(plan, scratch),
            "docker": lambda: run_docker(plan, scratch),
        }
        for name in checks:
            try:
                elapsed = timed(name, runners[name])
                timings.append((name, elapsed))
            except Exception:
                summary_append(f"- **Failed** `{name}`\n")
                raise
    summary_append("\n| Phase | Duration |\n| --- | ---: |\n")
    for name, elapsed in timings:
        summary_append(f"| `{name}` | {elapsed:.1f}s |\n")


def main(args):
    ENV["GIT_NO_REPLACE_OBJECTS"] = "1"
    verify.require(bool(args) and args[0] in ("plan", "run"), "Usage: pr_gate.py plan|run [--allow-dirty] [BASE]")
    cmd = args[0]
    rest = list(args[1:])
    allow_dirty = False
    if "--allow-dirty" in rest:
        allow_dirty = True
        rest.remove("--allow-dirty")
    base_arg = rest[0] if rest else None
    plan = build_plan(base_arg=base_arg, allow_dirty=allow_dirty)
    if cmd == "plan":
        output_write(
            dict(
                mode=plan["inputs"]["mode"],
                draft=plan["draft"],
                checks=",".join(plan["checks"]),
                mise_tools=plan["mise_tools"],
                needs_go_cache=plan["needs_go_cache"],
                needs_tools_cache=plan["needs_tools_cache"],
                needs_docker_cache=plan["needs_docker_cache"],
                base=plan["inputs"]["base"] or "",
                tested=plan["inputs"]["tested"],
                head=plan["inputs"].get("head") or "",
            )
        )
        print(json.dumps(plan, indent=2, sort_keys=True))
        return
    execute_plan(plan)


if __name__ == "__main__":
    main(sys.argv[1:])
