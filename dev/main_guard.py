"""Post-merge main guard: range analysis, automatic bisect, revert PRs, cache pruning and deep planning."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

ENV = os.environ


def run_cmd(*args, cwd=None, env=None, capture=False, check=True):
    merged = ENV.copy()
    if env:
        merged.update(env)
    return subprocess.run(
        args,
        cwd=cwd,
        env=merged,
        text=True,
        capture_output=capture,
        check=check,
    )


def git_out(*args, cwd=None):
    return run_cmd("git", "--no-replace-objects", *args, cwd=cwd, capture=True).stdout.strip()


def output_write(values):
    path = ENV.get("GITHUB_OUTPUT")
    if not path:
        return
    with open(path, "a", encoding="utf-8") as stream:
        for key, value in values.items():
            encoded = "true" if value is True else "false" if value is False else str(value)
            stream.write(f"{key}={encoded}\n")


def summary_append(text):
    path = ENV.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as stream:
            stream.write(text)


def last_successful_sha(workflow_file, branch, events=("push",)):
    repo = ENV.get("GITHUB_REPOSITORY")
    if not repo:
        return ""
    candidates = []
    for event in events:
        proc = run_cmd(
            "gh",
            "api",
            f"repos/{repo}/actions/workflows/{workflow_file}/runs?branch={branch}&event={event}&status=success&per_page=1",
            capture=True,
            check=False,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            continue
        data = json.loads(proc.stdout)
        for run in data.get("workflow_runs", []):
            sha = run.get("head_sha", "")
            if re.fullmatch(r"[0-9a-f]{40}", sha):
                candidates.append((run.get("run_number", 0), sha))
    if not candidates:
        return ""
    return max(candidates, key=lambda item: item[0])[1]


def is_ancestor(base, head):
    if not base or not re.fullmatch(r"[0-9a-f]{40}", base):
        return False
    proc = run_cmd("git", "--no-replace-objects", "merge-base", "--is-ancestor", base, head, check=False)
    return proc.returncode == 0


def changed_files(base, head):
    if not base:
        return []
    out = git_out("diff", "--name-only", "--no-renames", base, head)
    return [line for line in out.splitlines() if line]


def cmd_range(branch="main"):
    head = git_out("rev-parse", "HEAD")
    forced = ENV.get("GITHUB_EVENT_NAME") == "workflow_dispatch"
    base = last_successful_sha("main-guard.yml", branch, events=("push", "workflow_dispatch"))
    if base == head and not forced:
        result = dict(base=base, head=head, commits=0, skip=True, docs_only=False, refresh_cache=False)
    elif base != head and is_ancestor(base, head):
        commits = int(git_out("rev-list", "--first-parent", "--count", f"{base}..{head}"))
        files = changed_files(base, head)
        docs_only = (not forced) and bool(files) and all(f.endswith(".md") for f in files)
        mod_touched = any(f in {"go.mod", "go.sum", "dev/tools/go.mod", "dev/tools/go.sum"} for f in files)
        result = dict(
            base=base,
            head=head,
            commits=commits,
            skip=False,
            docs_only=docs_only,
            refresh_cache=forced or mod_touched or commits >= 10,
        )
    else:
        parent = run_cmd("git", "--no-replace-objects", "rev-parse", "--verify", "HEAD^", capture=True, check=False)
        fallback = parent.stdout.strip() if parent.returncode == 0 else ""
        result = dict(
            base=fallback,
            head=head,
            commits=1,
            skip=False,
            docs_only=False,
            refresh_cache=True,
        )
    output_write(result)
    print(json.dumps(result, indent=2, sort_keys=True))


def test_revision(worktree, test_cmd):
    env = ENV | dict(GOTOOLCHAIN="local", GOWORK="off", GOENV="off", GOFLAGS="")
    if test_cmd:
        proc = subprocess.run(test_cmd, cwd=worktree, env=env, shell=True, check=False)
        return proc.returncode == 0
    build = subprocess.run(["go", "build", "-mod=readonly", "./..."], cwd=worktree, env=env, check=False)
    if build.returncode != 0:
        return False
    race = subprocess.run(["go", "test", "-mod=readonly", "-count=1", "-race", "./..."], cwd=worktree, env=env, check=False)
    return race.returncode == 0


def find_culprit(last_green, head, test_cmd=None, repo_root=None):
    commits = git_out("rev-list", "--first-parent", "--reverse", f"{last_green}..{head}", cwd=repo_root).splitlines()
    if not commits:
        return dict(culprit_sha=head, culprit_short=head[:7], culprit_subject=git_out("show", "-s", "--format=%s", head, cwd=repo_root), commits_in_range=0)
    if len(commits) == 1:
        sha = commits[0]
        return dict(
            culprit_sha=sha,
            culprit_short=sha[:7],
            culprit_subject=git_out("show", "-s", "--format=%s", sha, cwd=repo_root),
            commits_in_range=1,
        )
    root = repo_root or os.getcwd()
    with tempfile.TemporaryDirectory(prefix="bisect-wt.") as temp:
        wt = Path(temp, "tree")
        run_cmd("git", "worktree", "add", "--detach", str(wt), head, cwd=root)
        try:
            lo, hi = 0, len(commits) - 1
            while lo < hi:
                mid = (lo + hi) // 2
                sha = commits[mid]
                run_cmd("git", "checkout", "--quiet", "--detach", sha, cwd=str(wt))
                if test_revision(str(wt), test_cmd):
                    lo = mid + 1
                else:
                    hi = mid
            culprit = commits[lo]
        finally:
            run_cmd("git", "worktree", "remove", "--force", str(wt), cwd=root, check=False)
    return dict(
        culprit_sha=culprit,
        culprit_short=culprit[:7],
        culprit_subject=git_out("show", "-s", "--format=%s", culprit, cwd=repo_root),
        commits_in_range=len(commits),
    )


def cmd_bisect(last_green, head, test_cmd=None):
    if not is_ancestor(last_green, head):
        result = dict(
            culprit_sha=head,
            culprit_short=head[:7],
            culprit_subject=git_out("show", "-s", "--format=%s", head),
            commits_in_range=1,
        )
    else:
        result = find_culprit(last_green, head, test_cmd=test_cmd)
    output_write(result)
    summary_append(
        f"\n### Main Guard Failure — Culprit Isolated\n\n"
        f"* Culprit commit: `{result['culprit_sha']}` ({result['culprit_subject']})\n"
        f"* Commits searched in range: `{result['commits_in_range']}`\n"
    )
    print(json.dumps(result, indent=2, sort_keys=True))


def cmd_open_revert(culprit_sha, base_branch="main"):
    repo = ENV.get("GITHUB_REPOSITORY", "")
    short = culprit_sha[:7]
    slug = re.sub(r"[^a-zA-Z0-9._-]+", "-", base_branch)
    revert_branch = f"auto-revert/{slug}-{short}"
    existing = run_cmd(
        "gh", "pr", "list", "--state", "open", "--head", revert_branch, "--json", "number,url",
        capture=True, check=False,
    )
    if existing.returncode == 0 and existing.stdout.strip():
        prs = json.loads(existing.stdout)
        if prs:
            print(f"Revert PR already open: {prs[0]['url']}")
            output_write(dict(revert_pr=prs[0]["url"], revert_created=False))
            return

    subject = git_out("show", "-s", "--format=%s", culprit_sha)
    head = git_out("rev-parse", "HEAD")
    with tempfile.TemporaryDirectory(prefix="revert-wt.") as temp:
        wt = Path(temp, "tree")
        run_cmd("git", "worktree", "add", "--detach", str(wt), head)
        try:
            run_cmd("git", "checkout", "-B", revert_branch, cwd=str(wt))
            rev = run_cmd(
                "git",
                "-c", "user.name=github-actions[bot]",
                "-c", "user.email=41898282+github-actions[bot]@users.noreply.github.com",
                "revert", "--no-edit", culprit_sha,
                cwd=str(wt),
                capture=True,
                check=False,
            )
            if rev.returncode != 0:
                summary_append(
                    f"\n> Auto-revert of `{short}` hit a conflict and requires manual resolution.\n"
                )
                output_write(dict(revert_pr="", revert_created=False))
                return
            push = run_cmd(
                "git",
                "-c",
                "credential.helper=!f() { printf 'username=x-access-token\\npassword=%s\\n' \"$GH_TOKEN\"; }; f",
                "push",
                "--force-with-lease",
                "origin",
                f"HEAD:refs/heads/{revert_branch}",
                cwd=str(wt),
                capture=True,
                check=False,
            )
            if push.returncode != 0:
                summary_append(f"\n> Failed to push revert branch `{revert_branch}`.\n")
                output_write(dict(revert_pr="", revert_created=False))
                return
        finally:
            run_cmd("git", "worktree", "remove", "--force", str(wt), check=False)

    run_url = f"https://github.com/{repo}/actions/runs/{ENV.get('GITHUB_RUN_ID', '')}"
    body = (
        f"Automated revert created by `main-guard` after post-merge verification failed on `{base_branch}`.\n\n"
        f"- Breaking commit isolated by `git bisect`: `{culprit_sha}` (`{subject}`)\n"
        f"- Failed run: {run_url}\n"
    )
    pr = run_cmd(
        "gh", "pr", "create",
        "--base", base_branch,
        "--head", revert_branch,
        "--title", f'Revert "{subject}" (auto-revert {short})',
        "--body", body,
        capture=True,
        check=False,
    )
    url = pr.stdout.strip() if pr.returncode == 0 else ""
    if not url and repo:
        compare = f"https://github.com/{repo}/compare/{base_branch}...{revert_branch}?expand=1"
        summary_append(f"* Revert branch pushed (`{revert_branch}`), open PR manually: {compare}\n")
    else:
        summary_append(f"* Auto-revert PR: {url}\n")
    output_write(dict(revert_pr=url, revert_created=bool(url)))
    print(f"Created revert PR: {url or revert_branch}")


def cmd_prune_caches(prefix, keep_str):
    repo = ENV.get("GITHUB_REPOSITORY")
    if not repo:
        return
    keep = int(keep_str)
    proc = run_cmd("gh", "api", "--paginate", "--slurp", f"repos/{repo}/actions/caches?per_page=100", capture=True, check=False)
    if proc.returncode != 0 or not proc.stdout.strip():
        return
    caches = []
    for page in json.loads(proc.stdout):
        caches.extend(page.get("actions_caches", []))
    matched = [c for c in caches if c.get("key", "").startswith(prefix)]
    matched.sort(key=lambda c: c.get("created_at", ""), reverse=True)
    for stale in matched[keep:]:
        cid = stale["id"]
        print(f"Pruning stale cache {cid}: {stale['key']}", flush=True)
        run_cmd("gh", "api", "--method", "DELETE", f"repos/{repo}/actions/caches/{cid}", check=False)


def classify_deep(files):
    run_data = False
    run_messaging = False
    run_product = False
    run_images_security = False
    for path in files:
        if path.endswith(".md") and not path.startswith("dev/templates/"):
            continue
        if (
            path.startswith(
                (
                    "internal/platform/postgres/",
                    "internal/platform/redis/",
                    "dev/migrate/",
                    "tests/integration/",
                    "tests/adoption/testdata/notes/",
                )
            )
            or path in {"dev/migrations.py", "deploy/postgres.sql", "deploy/valkey.conf", "dev/policy/data-tests.txt"}
            or path in {"go.mod", "go.sum", "build/Dockerfile", "build/docker-bake.hcl", "dev/generator/project.go"}
        ):
            run_data = True
        if (
            path.startswith(
                (
                    "internal/platform/event/",
                    "internal/platform/idempotency/",
                    "internal/platform/inbox/",
                    "internal/platform/jetstream/",
                    "internal/platform/jobs/",
                    "internal/platform/outbox/",
                    "internal/platform/web/",
                    "tests/messaging/",
                    "tests/e2e/",
                    "tests/resilience/",
                    "tests/compatibility/",
                    "tests/adoption/",
                    "deploy/nats/",
                    "api/events/",
                    "dev/migrate/",
                    "dev/generator/",
                    "dev/templates/",
                )
            )
            or path in {"dev/policy/messaging-tests.txt", "go.mod", "go.sum", "build/Dockerfile", "build/docker-bake.hcl"}
        ):
            run_messaging = True
        if (
            path.startswith(("dev/generator/", "dev/templates/", "dev/internal/profile/", "build/"))
            or path
            in {
                "dev/product.sh",
                "dev/ci.sh",
                "dev/verify.py",
                "dev/pr_gate.py",
                "dev/tools.sh",
                ".github/workflows/ci.yml",
                ".github/workflows/candidate.yml",
                "justfile",
                "mise.toml",
                "mise.lock",
                "go.mod",
                "go.sum",
                "dev/tools/go.mod",
                "dev/tools/go.sum",
            }
        ):
            run_product = True
        if (
            path.startswith(("services/", "internal/", "build/", "deploy/", "dev/tools/"))
            or path
            in {
                "go.mod",
                "go.sum",
                "mise.toml",
                "mise.lock",
                "dev/images.sh",
                "dev/smoke.sh",
                "dev/security.py",
                "dev/evidence.py",
                "dev/policy/exceptions.json",
            }
        ):
            run_images_security = True
    return dict(
        run_data=run_data,
        run_messaging=run_messaging,
        run_product=run_product,
        run_images_security=run_images_security,
    )


def cmd_deep_plan(force_all="false", branch="main"):
    head = git_out("rev-parse", "HEAD")
    base = last_successful_sha("main-deep.yml", branch, events=("push", "schedule", "workflow_dispatch"))
    if force_all == "true" or ENV.get("GITHUB_EVENT_NAME") == "schedule" or not is_ancestor(base, head):
        flags = dict(run_data=True, run_messaging=True, run_product=True, run_images_security=True)
        reason = "scheduled, forced, or initial baseline"
    elif base == head:
        flags = dict(run_data=False, run_messaging=False, run_product=False, run_images_security=False)
        reason = "already verified on HEAD"
    else:
        files = changed_files(base, head)
        flags = classify_deep(files)
        reason = f"{len(files)} changed files since {base[:7]}"
    result = dict(base=base, head=head, reason=reason, **flags)
    output_write(result)
    summary_append(
        f"### Main Deep Plan ({reason})\n\n"
        f"* `data-integration`: `{flags['run_data']}`\n"
        f"* `messaging-core` + `messaging-exports`: `{flags['run_messaging']}`\n"
        f"* `product-adoption`: `{flags['run_product']}`\n"
        f"* `images-security`: `{flags['run_images_security']}`\n"
    )
    print(json.dumps(result, indent=2, sort_keys=True))


def main(args):
    ENV["GIT_NO_REPLACE_OBJECTS"] = "1"
    if not args:
        raise SystemExit("Usage: main_guard.py range|bisect|open-revert|prune-caches|deep-plan ...")
    cmd = args[0]
    if cmd == "range":
        cmd_range(args[1] if len(args) > 1 else "main")
    elif cmd == "bisect":
        cmd_bisect(args[1], args[2], args[3] if len(args) > 3 else None)
    elif cmd == "open-revert":
        cmd_open_revert(args[1], args[2] if len(args) > 2 else "main")
    elif cmd == "prune-caches":
        cmd_prune_caches(args[1], args[2])
    elif cmd == "deep-plan":
        cmd_deep_plan(args[1] if len(args) > 1 else "false", args[2] if len(args) > 2 else "main")
    else:
        raise SystemExit(f"Unknown main_guard command: {cmd}")


if __name__ == "__main__":
    main(sys.argv[1:])
