"""Integrate independent reviewed heads from a trusted maintainer checkout."""
import json
import re
import subprocess
import sys
import time

BASE = "main"
CHECK = "repository-required"
REPO = "repos/{owner}/{repo}"


def read(*args):
    return json.loads(subprocess.check_output(["gh", *args], timeout=45))


def inspect(number):
    return read("pr", "view", number, "--json",
                "state,isDraft,isCrossRepository,baseRefName,headRefOid,"
                "mergeStateStatus,reviewDecision,statusCheckRollup")


def drain(heads):
    turn = pending = None
    parked = {}
    deadline = time.monotonic() + 5400
    while heads:
        if time.monotonic() >= deadline:
            sys.exit(f"Timed out. Reconcile open PRs {list(heads)} and parked PRs {parked}")
        stale = None
        for number in [turn] if turn else list(heads):
            head = heads[number]
            pr = inspect(number)
            current = pr["headRefOid"]
            state = pr["mergeStateStatus"]
            print(f"#{number} {current} {state}", flush=True)
            reason = None
            if (pr["state"] != "OPEN" or pr["isDraft"] or pr["isCrossRepository"]
                    or pr["baseRefName"] != BASE):
                reason = "expected an open, ready PR in this repository into " + BASE
            elif state == "DIRTY":
                reason = "resolve conflicts and review again"
            elif pr["reviewDecision"] in ("CHANGES_REQUESTED", "REVIEW_REQUIRED"):
                reason = "complete review before integrating"
            elif current != head:
                if pending and [p["sha"] for p in read(
                        "api", REPO + "/git/commits/" + current)["parents"]] == [head, pending]:
                    heads[number] = head = current
                    pending = None
                else:
                    reason = "review the new head"
            checks = [c for c in pr["statusCheckRollup"] if c.get("name") == CHECK]
            if not reason and any(c.get("conclusion") not in (None, "", "SUCCESS") for c in checks):
                reason = "required verification did not pass"
            if reason:
                print(f"Parked #{number}: {reason}", file=sys.stderr)
                parked[number] = reason
                del heads[number]
                turn = pending = None
                continue
            if pending:
                break
            if state == "BEHIND" and stale is None:
                stale = number
            if state == "CLEAN" and len(checks) == 1 and checks[0].get("conclusion") == "SUCCESS":
                base = read("api", REPO + "/git/ref/heads/" + BASE)["object"]["sha"]
                if read("api", REPO + f"/compare/{base}...{head}", "--jq", ".behind_by"):
                    stale = number
                    continue
                runs = read("api", REPO + f"/commits/{base}/check-runs?per_page=100")["check_runs"]
                for run in runs:
                    if (run["name"] in ("main-guard", "main-integrity", "main-health") and run["app"]["id"] == 15368
                            and run["conclusion"] in ("failure", "timed_out", "action_required")):
                        sys.exit(f"Repair {run['name']} on {base} before integrating more work")
                subprocess.run(["gh", "pr", "merge", number, "--squash",
                                "--match-head-commit", head], check=True, timeout=90)
                if not read("api", REPO + "/pulls/" + number)["merged"]:
                    sys.exit(f"Reconcile the merge of #{number} before continuing")
                del heads[number]
                turn = None
                deadline = time.monotonic() + 5400
                break
        else:
            if stale:
                base = read("api", REPO + "/git/ref/heads/" + BASE)["object"]["sha"]
                if not read("api", REPO + f"/compare/{base}...{heads[stale]}", "--jq", ".behind_by"):
                    time.sleep(3)
                    continue
                subprocess.run(["gh", "api", REPO + f"/pulls/{stale}/update-branch", "--method", "PUT",
                                "-f", "expected_head_sha=" + heads[stale]], check=True, timeout=45)
                turn, pending = stale, base
        if heads:
            time.sleep(3)
    if parked:
        sys.exit(f"Review parked PRs before resuming: {parked}")


if __name__ == "__main__":
    items = sys.argv[1:]
    if not items or not all(re.fullmatch(r"[1-9][0-9]*@[a-f0-9]{40}", item) for item in items):
        sys.exit("Usage: python3 -I dev/merge_queue.py NUMBER@FULL_HEAD_SHA ...")
    heads = dict(item.split("@") for item in items)
    if len(heads) != len(items):
        sys.exit("Pass each PR once")
    drain(heads)
