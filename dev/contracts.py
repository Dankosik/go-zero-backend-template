"""Compare committed contract data. Only the tested checkout may execute code."""
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile


BUF_POLICY = """version: v2
lint:
  use: [STANDARD]
  disallow_comment_ignores: true
breaking:
  use: [FILE]
"""


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def git(*args):
    return subprocess.check_output(["git", "--no-replace-objects", *args])


def snapshot(commit):
    files = {}
    require(re.fullmatch("[0-9a-f]{40}", commit) and
            git("cat-file", "-t", commit) == b"commit\n", "Expected a full commit SHA")
    tree = git("ls-tree", "-rz", commit, "--", "api/http", "api/proto", "services")
    for record in tree.decode().split("\0"):
        if not record:
            continue
        header, name = record.split("\t", 1)
        mode, kind, oid = header.split()
        require(kind == "blob" and mode in ("100644", "100755"),
                f"Expected a regular Git blob at {name!r}")
        files[name] = oid
    return files


def commands(files):
    found = {}
    for name in files:
        command = re.fullmatch(r"services/([^/]+)/cmd/([^/]+)/[^/]+\.go", name)
        if command and not name.endswith("_test.go"):
            owner, role = command.groups()
            found[f"{owner}/{role}"] = []
    for target in found:
        owner, role = target.split("/")
        if owner == role:
            profile = json.loads(git("cat-file", "blob", files[f"services/{owner}/service.profile"]))
            if peer := profile.get("rpcClient"):
                found[target] = [f"{peer}/{peer}"]
    return found


def check_targets(plan, old, new):
    targets = {t["id"]: t for t in plan["targets"]}
    before, after = commands(old), commands(new)
    require(after and len(targets) == len(plan["targets"]) and targets.keys() == after.keys(),
            "Plan and committed commands differ")
    for name, peers in after.items():
        require(targets[name]["peers"] == peers, f"{name}: RPC peers differ from service profile")
        for peer in peers:
            require(peer in targets and targets[peer]["kind"] == "rpc",
                    f"{name}: missing RPC provider {peer}")
    return dict(added=sorted(after.keys() - before.keys()),
                removed=sorted(before.keys() - after.keys()),
                changed_peers={key: dict(base=before[key], tested=after[key])
                               for key in before.keys() & after.keys() if before[key] != after[key]})


def contracts(files, prefix, extension):
    return {path.removeprefix(prefix): oid for path, oid in files.items()
            if path.startswith(prefix) and path.endswith(extension)}


def contract_path(service, kind):
    if kind == "api":
        return f"api/http/{service}.api"
    if kind == "rpc":
        return f"api/proto/{service}/v1/{service}.proto"
    return None


def check_sources(plan, files):
    expected = set()
    for target in plan["targets"]:
        service, command = target["id"].split("/")
        if command != service:
            continue
        if source := contract_path(service, target["kind"]):
            expected.add(source)
    actual = {name for name in files if name.startswith("api/") and name.endswith((".api", ".proto"))}
    require(actual == expected, f"Unregistered or missing contract sources: {sorted(actual ^ expected)}")


def check_proto(old, new):
    if not old and not new:
        return dict(status="not_applicable", reason="No Protobuf contracts in either tree")
    require(new, "Cannot remove the last Protobuf contract")
    checks = dict(policy="FILE", lint="STANDARD", status="pass" if old else "new_baseline")
    with tempfile.TemporaryDirectory() as work:
        for version, files in (("base", old), ("tested", new)):
            if not files:
                continue
            root = Path(work, version)
            for name, oid in files.items():
                require(all(part and part[0] != "." and part != "vendor" for part in name.split("/")),
                        f"Unsupported Protobuf path {name!r}")
                dest = root / name
                dest.parent.mkdir(parents=True, exist_ok=True)
                with dest.open("xb") as f:
                    f.write(git("cat-file", "blob", oid))
            (root / "buf.yaml").write_text(BUF_POLICY)
            if version == "tested":
                subprocess.run(["buf", "lint"], cwd=root, check=True)
            image = Path(work, version + ".binpb")
            subprocess.run(["buf", "build", "-o", image], cwd=root, check=True)
            checks[version] = hashlib.sha256(image.read_bytes()).hexdigest()
        if old:
            subprocess.run(["buf", "breaking", "../tested.binpb", "--against", "../base.binpb",
                            "--config", "buf.yaml"], cwd=Path(work, "tested"), check=True)
    return checks


def check_http(old, new):
    if not old and not new:
        return dict(status="not_applicable", reason="No HTTP contracts in either tree")
    removed = sorted(old.keys() - new.keys())
    require(not removed, f"HTTP contract removal requires a retirement decision: {removed}")
    changes = {name: dict(base=old.get(name), tested=oid)
               for name, oid in new.items() if old.get(name) != oid}
    status = "new_baseline" if not old else "changed" if changes else "unchanged"
    return dict(status=status, changed_blobs=changes, owner_review_required=sorted(changes))


def main(folder):
    receipt = folder / "compatibility.json"
    require(folder.is_absolute() and not receipt.exists(), "Use a fresh absolute evidence directory")
    inputs = json.loads((folder / "inputs.json").read_bytes())
    plan = json.loads((folder / "plan.json").read_bytes())
    report = {key: inputs[key] for key in ("tested", "tree", "base", "mode")}
    require(inputs["mode"] in ("product", "template"), "Unknown repository mode")
    base, tested = inputs["base"], inputs["tested"]
    require(base != tested and
            git("rev-parse", "HEAD", "HEAD^{tree}").decode().split() == [tested, inputs["tree"]],
            "Expected the tested commit, its tree and a distinct baseline")
    if base is None:
        require(len(git("rev-list", "--parents", "-n1", "HEAD").split()) == 1,
                "Only a root commit can bootstrap contracts")
        old, new = {}, snapshot(tested)
    else:
        old, new = snapshot(base), snapshot(tested)
        git("merge-base", "--is-ancestor", base, tested)
    report.update(check_targets(plan, old, new))
    report["rpc"] = check_proto(*(contracts(files, "api/proto/", ".proto") for files in (old, new)))
    report["http"] = check_http(*(contracts(files, "api/http/", ".api") for files in (old, new)))
    check_sources(plan, new)
    report["fixture"] = dict(status="not_applicable", reason="Product owns its release fixtures")
    if inputs["mode"] == "template":
        subprocess.run([sys.executable, "-IB", "tests/compatibility/test_contracts.py"], check=True)
        fixture = subprocess.check_output([sys.executable, "-IB", "tests/compatibility/reference.py"])
        report["fixture"] = json.loads(fixture)
        require(report["fixture"]["status"] == "pass", "Incomplete compatibility fixture")
    migrations = dict(status="not_applicable", reason="No database")
    if "dev/migrate" in plan["tools"]:
        migrations = json.loads(subprocess.check_output([
            sys.executable, "-IB", "dev/migrations.py", "check", inputs["base"] or ""]))
    else:
        require(not any("/migrations/" in path for path in old.keys() | new.keys()),
                "Restore migration history and its tool before verification")
    report.update(schema=1, release="first-release", status="pass", rollback_authorized=False,
                  migrations=migrations,
                  events=dict(status="not_applicable", reason="No messaging"),
                  jobs=dict(status="not_applicable", reason="No durable jobs"))
    with receipt.open("x") as f:
        json.dump(report, f, sort_keys=True, indent=2)
        f.write("\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
