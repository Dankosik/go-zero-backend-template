"""Verify Go test events, including subtests and the roots of each full suite."""
import json
import subprocess
import sys

if sys.argv[1:4] != ["--", "go", "test"]:
    sys.exit("usage: check_no_skip.py -- go test [flags] ./...")
args = sys.argv[4:]
required = set()
if "./..." in args:
    required.update({"tests/contract", "internal/platform/postgres", "examples/invitations/internal/svc"})
    if "-tags=integration" in args or "integration" in args:
        required.update({"tests/adoption", "tests/authentication", "tests/e2e", "tests/integration/jetstream"})
if "-tags=keycloak" in args or "keycloak" in args:
    required.add("tests/authentication/keycloak")
module = subprocess.check_output(["go", "list", "-m"], text=True).strip()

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
missing = required - {package.removeprefix(module + "/") for package, _ in passed}
if run.returncode or failed or active or missing or not passed:
    sys.exit(f"Test run failed: {len(passed)} passed, unfinished={active}, missing={missing}")
print(f"{len(passed)} tests and subtests passed, 0 skipped, {len(empty)} packages without test files")
