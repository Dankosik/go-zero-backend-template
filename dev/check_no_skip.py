"""Verify Go test events, including subtests, shards and the roots of each full suite."""

import json
import re
import subprocess
import sys
from pathlib import Path

TEST_FUNC_PATTERN = re.compile(r"^func (Test(?:[^a-z]\w*)?)\s*\(\s*\w+\s+\*testing\.T\s*\)", re.MULTILINE)
TEST_WEIGHTS = {
    "tests/adoption": {
        "TestInvitationObligations": 4,
        "TestStandaloneLibraryAdoptionModes": 4,
        "TestBookingAdoption": 3,
        "TestData": 3,
        "TestInvitationsRollout": 3,
        "TestCache": 2,
        "TestInvitationEventMailAdoption": 2,
        "TestInvitations": 2,
        "TestInventoryPaymentsSagaAdoption": 2,
    },
    "examples/invitations/integration": {
        "TestEventMailReconcileAndRedrive": 3,
        "TestInvitationEventMailDelivery": 3,
        "TestInvitationMailDiagnosticSignalsAndRecovery": 3,
        "TestInvitationMailProcessCrashAndNetworkRecovery": 3,
        "TestInvitationMailRecovery": 3,
        "TestInvitationRelayRunnerLifecycle": 3,
        "TestInvitationsPublicationRepair": 3,
    },
}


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


def list_package_tests(pkg):
    out = subprocess.check_output(
        ["go", "list", "-tags=integration", "-json=Dir,TestGoFiles,XTestGoFiles", pkg],
        text=True,
    )
    info = json.loads(out)
    root = Path(info["Dir"])
    tests = []
    for name in info.get("TestGoFiles", []) + info.get("XTestGoFiles", []):
        tests.extend(TEST_FUNC_PATTERN.findall((root / name).read_text()))
    return sorted(tests)


def integration_packages(module):
    base = list_packages([])
    integ = list_packages(["-tags=integration"])
    prefix = module + "/"
    return sorted(
        path.removeprefix(prefix)
        for path, (files, has_tests) in integ.items()
        if has_tests and base.get(path, ((), False))[0] != files
    )


def select_test_shard(shard, pkg, parallel):
    match = re.fullmatch(r"[^/]+-(\d+)/(\d+)", shard)
    index, total = int(match[1]), int(match[2])
    if total < 1 or index >= total:
        sys.exit(f"Invalid test shard: {shard}")
    tests = list_package_tests(f"./{pkg}")
    weights = TEST_WEIGHTS.get(pkg, {})
    ordered = sorted(tests, key=lambda name: (-weights.get(name, 1), name))
    buckets = [[] for _ in range(total)]
    loads = [0] * total
    for name in ordered:
        bucket = min(range(total), key=lambda idx: (loads[idx], len(buckets[idx]), idx))
        buckets[bucket].append(name)
        loads[bucket] += weights.get(name, 1)
    selected = sorted(buckets[index])
    if not selected:
        sys.exit(f"Shard {shard} matched no tests in {pkg}")
    pattern = "^(" + "|".join(re.escape(name) for name in selected) + ")$"
    return [f"-parallel={parallel}", "-run", pattern, f"./{pkg}"], {pkg}, set(selected)


def resolve_shard(shard, module):
    if re.fullmatch(r"adoption-(\d+)/(\d+)", shard):
        return select_test_shard(shard, "tests/adoption", 1)
    if re.fullmatch(r"examples-invitations-(\d+)/(\d+)", shard):
        return select_test_shard(shard, "examples/invitations/integration", 2)

    packages = integration_packages(module)

    def has_prefix(path, prefix):
        return path == prefix or path.startswith(prefix + "/")

    def is_messaging(path):
        return has_prefix(path, "examples/messaging")

    def is_messaging_audit(path):
        return has_prefix(path, "examples/messaging/audit")

    def is_messaging_core(path):
        return path == "examples/messaging/integration" or has_prefix(path, "examples/messaging/projection")

    def is_invitations(path):
        return has_prefix(path, "examples/invitations")

    def is_payments(path):
        return has_prefix(path, "examples/payments") or has_prefix(path, "examples/browser-confirm")

    def is_e2e_or_resilience(path):
        return has_prefix(path, "tests/e2e") or has_prefix(path, "tests/resilience")

    if shard == "examples-messaging":
        chosen = [p for p in packages if is_messaging(p)]
    elif shard == "examples-messaging-audit":
        chosen = [p for p in packages if is_messaging_audit(p)]
    elif shard == "examples-messaging-core":
        chosen = [p for p in packages if is_messaging_core(p)]
    elif shard == "examples-messaging-orders":
        chosen = [p for p in packages if is_messaging(p) and not is_messaging_audit(p) and not is_messaging_core(p)]
    elif shard == "examples-invitations":
        chosen = [p for p in packages if is_invitations(p)]
    elif shard == "examples-payments":
        chosen = [p for p in packages if is_payments(p)]
    elif shard == "examples-other":
        chosen = [
            p
            for p in packages
            if p.startswith("examples/") and not is_messaging(p) and not is_invitations(p) and not is_payments(p)
        ]
        if not chosen:
            sys.exit(f"Shard {shard} matched no packages")
        return ["-p=1", "-parallel=1", *(f"./{p}" for p in chosen)], set(chosen), set()
    elif shard == "tests-e2e-and-resilience":
        chosen = [p for p in packages if is_e2e_or_resilience(p)]
    elif shard == "tests-and-platform":
        chosen = [
            p
            for p in packages
            if p != "tests/adoption" and not p.startswith("examples/") and not is_e2e_or_resilience(p)
        ]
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
