"""Preview component adoption from trusted starter commits. Keep runtime removal separate."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
FEATURES = {"jobs", "outbox", "inbox", "idempotency"}
PROVENANCE = (".foundation.json", ".foundation-files.json")


def require(condition, reason):
    if not condition:
        raise SystemExit(reason)


def run(root, *args, data=None):
    return subprocess.check_output(args, cwd=root, input=data)


def git(root, *args, data=None):
    return run(root, "git", "--no-replace-objects", *args, data=data)


def generator(root, *args):
    run(root, "go", "run", "./dev/generator", *args)


def directory(name):
    path = Path(os.path.abspath(name))
    if sys.platform == "darwin" and path.parts[1:2] in (("var",), ("tmp",), ("etc",)):
        path = Path("/private", *path.parts[1:])
    require(path == Path(name).resolve(strict=True), f"Unsafe path {path}. Use a physical directory")
    return path


def revision(root, clean=True):
    require(not git(root, "rev-parse", "--show-prefix").strip(), "Use a Git repository root")
    if clean:
        require(not git(root, "status", "--porcelain", "--untracked-files=all"),
                f"Commit edits before preview or apply in {root}")
    tree = git(root, "ls-tree", "-r", "-z", "HEAD")
    require(all(line.startswith((b"100644 blob ", b"100755 blob "))
                for line in tree.split(b"\0") if line), f"Unsafe symlink or submodule in {root}")
    return git(root, "rev-parse", "HEAD").decode().strip()


def clone(source, target, sha):
    git(source, "clone", "-q", "--no-hardlinks", "--no-checkout", source, target)
    git(target, "checkout", "-q", "--detach", sha)


def export(starter, sha, target, module, keys):
    git(starter, "checkout", "-q", "--detach", sha)
    require(revision(starter) == sha, "Starter revision does not match approval or provenance")
    generator(starter, "new-project", module, target, *("--" + key for key in sorted(keys)))


def merge(old, stage, new, name):
    before, ours, theirs = (root / name for root in (old, stage, new))
    require(theirs.is_file(), f"{name}: removed starter asset needs manual review")
    data = theirs.read_bytes()
    if before.is_file():
        original = before.read_bytes()
        if original == data:
            return
        require(ours.is_file(), f"{name}: missing baseline file")
        if ours.read_bytes() != original:
            try:
                data = git(stage, "merge-file", "-p", ours, before, theirs)
            except subprocess.CalledProcessError:
                raise SystemExit(f"{name}: three-way merge conflict. Reconcile the edits first") from None
    else:
        require(not ours.exists(), f"{name}: conflicts with an existing product file")
        ours.parent.mkdir(parents=True, exist_ok=True)
    ours.write_bytes(data)


def requirements(root):
    mod = json.loads(run(root, "go", "mod", "edit", "-json"))
    require(not mod.get("Replace"), "Product replacements need manual review")
    return {entry["Path"]: entry["Version"] for entry in mod["Require"]}


def dependencies(old, stage, new):
    baseline, current, selected = map(requirements, (old, stage, new))
    changes = []
    for path, version in selected.items():
        if current.get(path) == version or baseline.get(path) == version:
            continue
        require(path not in current or current[path] == baseline.get(path),
                f"{path}: conflicting dependency versions")
        changes.append(f"-require={path}@{version}")
    if changes:
        run(stage, "go", "mod", "edit", *changes)
    run(stage, "go", "mod", "tidy")
    resolved = requirements(stage)
    for path, version in current.items():
        if baseline.get(path) != version:
            require(resolved.get(path) == version, f"{path}: product dependency would change")


def migrations(root):
    result = {}
    version = 0
    for file in sorted(root.glob("*")):
        match = re.fullmatch(r"([0-9]{5})_([a-z][a-z0-9_]*\.sql)", file.name)
        require(match and int(match[1]) > version and match[2] not in result,
                f"{file}: invalid migration order or duplicate name")
        version = int(match[1])
        result[match[2]] = file.read_bytes()
    return result, version


def append_sql(old, stage, new):
    previous, _ = migrations(old)
    history, version = migrations(stage)
    proposed, _ = migrations(new)
    for suffix, data in previous.items():
        require(proposed.get(suffix) == data and suffix in history,
                f"{suffix}: starter SQL history changed. Supply an additive migration")
    for suffix, data in proposed.items():
        if suffix in previous:
            continue
        version += 1
        require(version <= 99999 and suffix not in history, f"{suffix}: migration conflict")
        stage.mkdir(exist_ok=True)
        (stage / f"{version:05d}_{suffix}").write_bytes(data)


def service(old, stage, new, owner, feature):
    root = Path("services", owner)
    subscriber = owner + "-inbox"
    profile = json.loads((stage / root / "service.profile").read_bytes())
    require(profile["name"] == owner, "Service owner mismatch")
    if feature == "inbox":
        generator(stage, "add-worker", owner, subscriber, "--inbox")
        return
    require(profile["kind"] == "api", "Choose an API owner for producer wiring")
    previous = set(profile.get("features", []))
    case = stage / root / "smoke" / subscriber / "case.json"
    has_inbox = case.is_file() and json.loads(case.read_bytes()).get("features") == ["inbox"]
    for path, flags in [(old, previous), (new, previous | {feature})]:
        args = ["--" + name for name in sorted(flags)]
        if peer := profile.get("rpcClient"):
            generator(path, "add-service", peer, "rpc")
            args.append("--rpc-client=" + peer)
        generator(path, "add-service", owner, "api", *args)
        if has_inbox:
            generator(path, "add-worker", owner, subscriber, "--inbox")
    append_sql(*(path / root / "migrations" for path in (old, stage, new)))
    paths = {file.relative_to(path) for path in (old, new) for output in (root, Path("tests"))
             for file in (path / output).rglob("*")
             if file.is_file() and "migrations" not in file.relative_to(path).parts}
    for name in sorted(paths):
        merge(old, stage, new, name)


def integrate(starter, stage, work, approved, owner, feature):
    old, new = work / "previous", work / "selected"
    provenance = json.loads((stage / PROVENANCE[0]).read_bytes(), object_pairs_hook=unique)
    previous = provenance["source_commit"]
    require(re.fullmatch("[0-9a-f]{40}", previous), "Invalid recorded starter")
    git(starter, "merge-base", "--is-ancestor", previous, approved)
    module = provenance["module"]
    require(json.loads(run(stage, "go", "mod", "edit", "-json"))["Module"]["Path"] == module,
            "Product module differs from provenance")
    keys = {key for key, value in provenance.items() if value == "true"}
    export(starter, previous, old, module, keys)
    for name in PROVENANCE:
        require((old / name).read_bytes() == (stage / name).read_bytes(), f"{name}: stale provenance")
    export(starter, approved, new, module, keys | {feature})
    selected = json.loads((new / PROVENANCE[0]).read_bytes())
    print("Selected components", ", ".join(sorted(k for k, v in selected.items() if v == "true")))
    for file in old.rglob("*"):
        if file.is_file():
            require((stage / file.relative_to(old)).is_file(), f"Missing asset {file.relative_to(old)}")
    names = {path.relative_to(root) for root in (old, new) for path in root.rglob("*") if path.is_file()}
    for name in sorted(names - {Path("go.mod"), Path("go.sum")}):
        merge(old, stage, new, name)
    service(old, stage, new, owner, feature)
    dependencies(old, stage, new)
    git(stage, "add", "-A")
    require(not git(stage, "ls-files", "--others"), "Product ignores files required by this component")
    expected = git(stage, "write-tree")
    generator(stage, "check")
    print(run(stage, "go", "run", "./dev/repo", "list", "--json").decode())
    run(stage, "go", "build", "-mod=readonly", "./...")
    subprocess.run(["go", "test", "-mod=readonly", "-count=1", "./..."], cwd=stage, check=True)
    require(git(stage, "write-tree") == expected and not git(stage, "diff", "--name-only") and
            not git(stage, "ls-files", "--others"), "Verification changed the staged product")
    return previous


def digest(data):
    return hashlib.sha256(data).hexdigest()


def patch(stage, *direction):
    diff = ("diff", "--cached", "--binary", "--no-ext-diff", "--no-renames", *direction, "--")
    changes = git(stage, *diff, ".", *(":(exclude)" + name for name in PROVENANCE))
    return changes + git(stage, *diff, *PROVENANCE)


def apply(root, patch):
    if patch:
        git(root, "apply", "--index", "--check", data=patch)
        git(root, "apply", "--index", data=patch)


def safe_paths(product, names):
    for name in names:
        path = product / name
        require(path.is_relative_to(product) and path == path.resolve() and
                (not path.exists() or path.is_file()), f"Unsafe destination {name}")


def preview(product, owner, feature, approved, destination):
    require(feature in FEATURES, "Choose jobs, outbox, inbox or idempotency")
    require(re.fullmatch("[a-z][a-z0-9]{0,30}", owner), "Invalid owner")
    require(revision(ROOT) == approved, "Use a clean starter checkout at the approved full SHA")
    base = revision(product)
    target = directory(Path(destination).parent) / Path(destination).name
    require(not target.exists() and not target.is_symlink() and
            not target.is_relative_to(product) and not target.is_relative_to(ROOT),
            "Choose a new plan directory outside both repositories")
    with tempfile.TemporaryDirectory(dir=target.parent) as temp:
        work = Path(temp)
        starter, stage = work / "starter", work / "product"
        clone(ROOT, starter, approved)
        clone(product, stage, base)
        previous = integrate(starter, stage, work, approved, owner, feature)
        diff = ("diff", "--cached", "--no-ext-diff", "--no-renames")
        forward, reverse = patch(stage), patch(stage, "-R")
        names = git(stage, *diff, "--name-only", "-z").decode().split("\0")[:-1]
        safe_paths(product, names)
        print(git(stage, *diff, "--stat").decode())
        tree = git(stage, "write-tree")
        apply(stage, reverse)
        require(revision(stage) == base, "Return patch failed")
        apply(stage, forward)
        require(git(stage, "write-tree") == tree, "Install patch differs from verified tree")
        require(revision(product) == base, "Stale product revision")
        if forward:
            git(product, "apply", "--index", "--check", data=forward)
        (work / "install.patch").write_bytes(forward)
        (work / "return.patch").write_bytes(reverse)
        record = dict(base=base, tree=tree.decode().strip(), owner=owner, feature=feature, paths=names,
                      previous=previous, approved=approved, install=digest(forward), undo=digest(reverse))
        metadata = (json.dumps(record, indent=2) + "\n").encode()
        (work / "plan.json").write_bytes(metadata)
        work.rename(target)
    print(f"Review {target}/install.patch and dev/component.md before applying.")
    print(digest(metadata))


def publish(product, plan, reviewed, undo):
    metadata = (plan / "plan.json").read_bytes()
    require(digest(metadata) == reviewed, "Plan differs from review")
    record = json.loads(metadata)
    require(revision(product, clean=not undo) == record["base"], "Stale product revision")
    safe_paths(product, record["paths"])
    if undo:
        require(git(product, "write-tree").decode().strip() == record["tree"] and
                not git(product, "diff", "--name-only"), "Return requires the complete uncommitted install")
    forward = (plan / "install.patch").read_bytes()
    reverse = (plan / "return.patch").read_bytes()
    require(digest(forward) == record["install"] and digest(reverse) == record["undo"],
            "Patch differs from review")
    apply(product, reverse if undo else forward)
    expected = git(product, "rev-parse", "HEAD^{tree}") if undo else record["tree"].encode()
    require(git(product, "write-tree").strip() == expected.strip(),
            "Published tree differs from review. Keep it uncommitted and recover from the retained plan")


def unique(pairs):
    require(len(dict(pairs)) == len(pairs), "Duplicate JSON field")
    return dict(pairs)


def check_removal(product, owner, deployed, report):
    candidate = revision(product)
    require(re.fullmatch("[a-z][a-z0-9]{0,30}", owner) and
            re.fullmatch("[0-9a-f]{40}", deployed) and candidate != deployed,
            "Expected an owner, deployed SHA and distinct committed removal candidate")
    git(product, "merge-base", "--is-ancestor", deployed, candidate)
    directory = f"services/{owner}/migrations"
    prior, current = (git(product, "ls-tree", "-r", "-z", sha, "--", directory)
                      for sha in (deployed, candidate))
    require(prior and current.startswith(prior), f"{owner}: migration history must remain intact")
    migrations(product / directory)
    evidence = json.loads(Path(report).read_bytes(), object_pairs_hook=unique)
    require(evidence["owner"] == owner and evidence["deployed"] == deployed and
            evidence["candidate"] == candidate, "Removal evidence is for a different owner or revision")
    for key in ("writers_stopped", "replay_closed", "restore_closed"):
        require(evidence[key] is True, f"Keep recovery available until {key}")
    for key in ("jobs", "deliveries", "quarantine"):
        require(type(evidence[key]) is int and evidence[key] == 0, f"Unresolved {key} block removal")


if __name__ == "__main__":
    os.environ.update(GOWORK="off", GOENV="off", GOTOOLCHAIN="local", GOFLAGS="", GIT_OPTIONAL_LOCKS="0")
    try:
        args = sys.argv[1:]
        if len(args) == 6 and args[0] == "preview":
            preview(directory(args[1]), *args[2:])
        elif len(args) == 4 and args[0] in ("apply", "return"):
            publish(directory(args[1]), directory(args[2]), args[3], args[0] == "return")
        elif len(args) == 5 and args[0] == "check-removal":
            check_removal(directory(args[1]), *args[2:])
        else:
            raise SystemExit("use preview PRODUCT OWNER FEATURE STARTER_SHA NEW_PLAN "
                             "or apply|return PRODUCT PLAN REVIEWED_DIGEST "
                             "or check-removal PRODUCT OWNER DEPLOYED_SHA REPORT")
    except (OSError, KeyError, ValueError, TypeError, subprocess.CalledProcessError) as err:
        raise SystemExit(str(err)) from None
