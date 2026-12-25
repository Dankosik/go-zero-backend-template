"""Verify Go test events, including subtests, shards and the roots of each full suite."""

import json
import re
import subprocess
import sys


def list_packages(extra):
    out = subprocess.check_output(
        ["go", "list", *extra, "-json=ImportPath,GoFiles,TestGoFiles,XTestGoFiles", "./..."],
        text=True,
    )
    decoder = json.JSONDecoder()
    idx, length = 0, len(out)
    packages = {}
    while idx < length:
        while idx < length and out[idx].isspace():
            idx += 1
        if idx >= length:
            break
        obj, idx = decoder.raw_decode(out, idx)
        files = tuple(sorted(obj.get("GoFiles", []) + obj.get("TestGoFiles", []) + obj.get("XTestGoFiles", [])))
        has_tests = bool(obj.get("TestGoFiles") or obj.get("XTestGoFiles"))
        packages[obj["ImportPath"]] = (files, has_tests)
    return packages


def integration_packages(module):
    base = list_packages([])
    integ = list_packages(["-tags=integration"])
    prefix = module + "/"
    return sorted(
        path.removeprefix(prefix)
        for path, (files, has_tests) in integ.items()
        if has_tests and base.get(path, ((), False))[0] != files
    )


def resolve_shard(shard, module):
    if match := re.fullmatch(r"adoption-(\d+)/(\d+)", shard):
        index, total = int(match[1]), int(match[2])
        if total < 1 or index >= total:
            sys.exit(f"Invalid adoption shard: {shard}")
        listed = subprocess.check_output(
            ["go", "test", "-tags=integration", "-list", "^Test", "./tests/adoption"],
            text=True,
        )
        tests = sorted(line.strip() for line in listed.splitlines() if line.startswith("Test"))
        selected = [name for i, name in enumerate(tests) if i % total == index]
        if not selected:
            sys.exit(f"Adoption shard {shard} matched no tests")
        pattern = "^(" + "|".join(re.escape(name) for name in selected) + ")$"
        return ["-parallel=1", "-run", pattern, "./tests/adoption"], {"tests/adoption"}, set(selected)

    packages = integration_packages(module)

    def is_messaging(path):
        return path == "examples/messaging" or path.startswith("examples/messaging/")

    def is_invitations(path):
        return path == "examples/invitations" or path.startswith("examples/invitations/")

    if shard == "examples-messaging":
        chosen = [p for p in packages if is_messaging(p)]
    elif shard == "examples-invitations":
        chosen = [p for p in packages if is_invitations(p)]
    elif shard == "examples-other":
        chosen = [p for p in packages if p.startswith("examples/") and not is_messaging(p) and not is_invitations(p)]
        if not chosen:
            sys.exit(f"Shard {shard} matched no packages")
        return ["-p=1", "-parallel=1", *(f"./{p}" for p in chosen)], set(chosen), set()
    elif shard == "tests-and-platform":
        chosen = [p for p in packages if p != "tests/adoption" and not p.startswith("examples/")]
    else:
        sys.exit(f"Unknown shard: {shard}")
    if not chosen:
        sys.exit(f"Shard {shard} matched no packages")
    return ["-parallel=2", *(f"./{p}" for p in chosen)], set(chosen), set()


argv = sys.argv[1:]
shard = None
if len(argv) >= 2 and argv[0] == "--shard":
    shard = argv[1]
    argv = argv[2:]
if argv[:3] != ["--", "go", "test"]:
    sys.exit("usage: check_no_skip.py [--shard NAME] -- go test [flags] [packages...]")
args = argv[3:]
module = subprocess.check_output(["go", "list", "-m"], text=True).strip()

required_packages, required_tests = set(), set()
if shard is not None:
    shard_args, required_packages, required_tests = resolve_shard(shard, module)
    args = [*args, *shard_args]
else:
    if "./..." in args:
        prefix = module + "/"
        required_packages.update(
            path.removeprefix(prefix)
            for path, (_, has_tests) in list_packages([]).items()
            if path.startswith(prefix + "internal/platform/")
            and (has_tests or not path.rsplit("/", 1)[-1].endswith("test"))
        )
        required_packages.update({"tests/contract", "examples/invitations/internal/svc"})
        if "-tags=integration" in args or "integration" in args:
            required_packages.update(
                {"tests/adoption", "tests/authentication", "tests/e2e", "tests/integration/jetstream"}
            )
    if "-tags=keycloak" in args or "keycloak" in args:
        required_packages.add("tests/authentication/keycloak")

active, passed, empty = set(), set(), set()
failed = False
with subprocess.Popen(["go", "test", "-json", *args], stdout=subprocess.PIPE) as run:
    for line in run.stdout:
        event = json.loads(line)
        action, package, test = event["Action"], event.get("Package"), event.get("Test")
        if action in ("output", "build-output"):
            output = event["Output"]
            if not test and output.endswith(f"\t{package}\t[no test files]\n"):
                empty.add(package)
            elif event.get("OutputType") != "frame":
                print(output, end="", flush=True)
        elif action in ("start", "run"):
            active.add((package, test))
        elif action in ("pass", "fail", "skip"):
            active.remove((package, test))
            if action == "pass" and test:
                passed.add((package, test))
            elif action == "fail" or (action == "skip" and (test or package not in empty)):
                print(f"{action}: {package} {test or ''}", file=sys.stderr)
                failed = True
missing_packages = required_packages - {package.removeprefix(module + "/") for package, _ in passed}
missing_tests = required_tests - {test for _, test in passed}
if run.returncode or failed or active or missing_packages or missing_tests or not passed:
    sys.exit(
        f"Test run failed: {len(passed)} passed, unfinished={active}, "
        f"missing_packages={missing_packages}, missing_tests={missing_tests}"
    )
print(f"{len(passed)} tests and subtests passed, 0 skipped, {len(empty)} packages without test files")
