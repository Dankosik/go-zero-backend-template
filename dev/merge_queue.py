"""Drain explicitly selected, reviewed PRs from a trusted maintainer checkout."""
import json
import re
import subprocess
import sys
import time


def read(*args):
    return json.loads(subprocess.check_output(["gh", *args], timeout=45))


def merge(number, head):
    path = f"repos/{{owner}}/{{repo}}/pulls/{number}"
    pending = None
    deadline = time.monotonic() + 5400
    while time.monotonic() < deadline:
        pr = read("pr", "view", number, "--json",
                  "state,isDraft,isCrossRepository,baseRefName,baseRefOid,headRefOid,"
                  "mergeStateStatus,statusCheckRollup")
        if (pr["state"] != "OPEN" or pr["isDraft"] or pr["isCrossRepository"]
                or pr["baseRefName"] != "main"):
            sys.exit(f"#{number} must be an open, ready PR from this repository into main")
        current = pr["headRefOid"]
        if current != head:
            if not pending or [p["sha"] for p in read(
                    "api", "repos/{owner}/{repo}/git/commits/" + current)["parents"]] != [head, pending]:
                sys.exit(f"#{number} changed. Review the new head before continuing")
            head, pending = current, None
        state = pr["mergeStateStatus"]
        print(f"#{number} {head} {state}", flush=True)
        if state == "DIRTY":
            sys.exit(f"Resolve conflicts on #{number} and review the result")
        if not pending:
            base = pr["baseRefOid"]
            comparison = read("api", f"repos/{{owner}}/{{repo}}/compare/{base}...{head}",
                              "--jq", ".behind_by")
            if comparison:
                subprocess.run(["gh", "api", path + "/update-branch", "--method", "PUT",
                                "-f", "expected_head_sha=" + head], check=True, timeout=45)
                pending = base
            else:
                checks = [c for c in pr["statusCheckRollup"] if c.get("name") == "repository-required"]
                if any(c.get("conclusion") not in (None, "", "SUCCESS") for c in checks):
                    sys.exit(f"Required verification did not pass on #{number}")
                if state == "CLEAN" and len(checks) == 1 and checks[0]["conclusion"] == "SUCCESS":
                    subprocess.run(["gh", "pr", "merge", number, "--squash",
                                    "--match-head-commit", head], check=True, timeout=90)
                    if not read("api", path)["merged"]:
                        sys.exit(f"#{number} has not merged")
                    return
        time.sleep(20)
    sys.exit(f"Timed out on #{number}. Check reviews, branch updates and Actions")


if __name__ == "__main__":
    items = sys.argv[1:]
    if not items or not all(re.fullmatch(r"[1-9][0-9]*@[a-f0-9]{40}", item) for item in items):
        sys.exit("Usage: python3 -I dev/merge_queue.py NUMBER@FULL_HEAD_SHA ...")
    for item in items:
        merge(*item.split("@"))
