"""Verify the service-owned SQL prefix and package the exact Linux release inputs."""
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tempfile

VERSION = "2.75.0"
SQUAWK = {
    ("Darwin", "arm64"): ("darwin-arm64", "7bf59e81ba20e523cf31bfad4cb2664fec300456bf9014b35cba6d49e5d5c5aa"),
    ("Linux", "x86_64"): ("linux-x64", "def514307e277cb4cd3a9de2c5c7b8eb1b600d02466afe45266b55737a2d6cc0"),
    ("Linux", "aarch64"): ("linux-arm64", "75deab7c0b2982f6806fdde1ba03d7505d06d5c906e34793d985177351d48b77"),
}
TRANSACTION = {"BEGIN", "COMMIT_TRANSACTION", "ROLLBACK_TRANSACTION", "PREPARE_TRANSACTION",
               "SAVEPOINT_CREATE", "ROLLBACK_TO_SAVEPOINT", "RELEASE_SAVEPOINT", "SET_TRANSACTION",
               "COMMIT_PREPARED", "ROLLBACK_PREPARED"}
TARGET = r"[a-z][a-z0-9]{0,30}"
FILE = re.compile(r"([0-9]{5})_[a-z][a-z0-9_]*\.sql")
FIXTURE = "tests/adoption/"


def require(ok, reason):
    if not ok:
        raise SystemExit(reason)


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def git(*args):
    return subprocess.check_output(["git", "--no-replace-objects", *args])


def squawk():
    label, sha = SQUAWK[platform.system(), platform.machine()]
    tool = Path(shutil.which("squawk") or ".tools/bin/squawk").absolute()
    if not tool.exists() or digest(tool.read_bytes()) != "sha256:" + sha:
        tool = Path(".tools/bin/squawk").absolute()
    if not tool.exists():
        tool.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=tool.parent) as work:
            download = Path(work, "squawk")
            subprocess.run(["curl", "-fsSL", "--proto", "=https", "--proto-redir", "=https",
                            "--max-time", "120", "--retry", "2", "-o", download,
                            f"https://github.com/sbdchd/squawk/releases/download/v{VERSION}/squawk-{label}"],
                           check=True)
            require(digest(download.read_bytes()) == "sha256:" + sha, "Squawk download mismatch")
            download.chmod(0o755)
            os.replace(download, tool)
    require(not tool.is_symlink() and digest(tool.read_bytes()) == "sha256:" + sha,
            "Squawk differs from its pin")
    return tool


def parse(tool, file):
    result = subprocess.run([tool, "--debug", "ast", file], cwd=file.parent, capture_output=True)
    require(result.returncode == 0, "Squawk could not parse SQL")
    tree = json.loads(result.stdout)
    require(tree["version"] == "0.1" and tree["stmts"], "Expected nonempty SQL")
    return [s["type"] for s in tree["stmts"]]


def lint(tool, name, data):
    validated = subprocess.run(["go", "run", "./dev/migrate", "--check"], input=data, capture_output=True)
    require(validated.returncode == 0, f"{name}: unsupported migration source")
    lines = [line.rstrip() for line in data.decode().splitlines()]
    non_tx = "-- +goose NO TRANSACTION" in lines
    up = "\n".join(lines[:lines.index("-- +goose Down")] if "-- +goose Down" in lines else lines)
    with tempfile.TemporaryDirectory() as work:
        file = Path(work, name).absolute()
        file.write_text(up)
        kinds = parse(tool, file)
        require(not TRANSACTION.intersection(kinds), f"{name}: Goose owns transaction boundaries")
        require(not non_tx or kinds == ["CREATE_INDEX"],
                f"{name}: expected one concurrent index")
        file.write_text("SET lock_timeout='1s';\nSET statement_timeout='5s';\n" + up)
        mode = "--no-assume-in-transaction" if non_tx else "--assume-in-transaction"
        result = subprocess.run([tool, "--pg-version=18", mode, "--reporter", "json", file],
                                cwd=work, capture_output=True)
        findings = json.loads(result.stdout)
        rules = sorted({item["rule_name"] for item in findings})
        require(result.returncode == 0 and findings == [], f"{name}: Squawk failed {rules}")


def sources(commit, scope):
    groups = {}
    if not commit:
        return groups
    tree = git("ls-tree", "-rz", commit, "--", *scope)
    for record in tree.decode().split("\0"):
        if not record:
            continue
        header, path = record.split("\t", 1)
        directory, sep, name = path.partition("/migrations/")
        if not sep:
            continue
        mode, kind, oid = header.split()
        match = FILE.fullmatch(name)
        require(re.fullmatch(rf"(?:{FIXTURE}testdata/{TARGET}/)?services/{TARGET}|{FIXTURE}{TARGET}", directory) and
                mode == "100644" and kind == "blob" and match, "Unexpected migration source")
        version = int(match[1])
        files = groups.setdefault(directory, [])
        require(version and (not files or version > files[-1]["version"]), "Invalid SQL version order")
        payload = git("cat-file", "blob", oid)
        files.append(dict(version=version, name=name, sha256=digest(payload)))
    return groups


def check(base, scope=("services", FIXTURE)):
    old, new = sources(base, scope), sources("HEAD", scope)
    for owner, files in old.items():
        if owner.startswith(FIXTURE):
            require(owner in new, f"{owner}: missing fixture migrations")
        else:
            require(new.get(owner, [])[:len(files)] == files, f"{owner}: applied migration inputs changed")
    tool = squawk() if new else None
    for owner, files in new.items():
        for entry in files:
            path = Path(owner, "migrations", entry["name"])
            data = path.read_bytes()
            require(not path.is_symlink() and digest(data) == entry["sha256"], "SQL differs from HEAD")
            lint(tool, path.name, data)
    profiles = {}
    for root in new:
        if root.startswith(FIXTURE):
            continue
        path = Path(root, "postgres.json")
        committed = git("ls-tree", "HEAD", "--", str(path))
        require(bool(committed) == path.exists() and
                (not committed or path.read_bytes() == git("show", f"HEAD:{path}")),
                "PostgreSQL selection differs from HEAD")
        profiles[root] = json.loads(subprocess.check_output(
            ["go", "run", "./dev/migrate", "--plan", Path(root).name]))
        require("river" not in profiles[root] or any(f["name"].endswith("_river.sql") for f in new[root]),
                f"{root}: expected the River grant migration")
    return dict(status="pass" if new else "not_applicable", owners=new, profiles=profiles,
                squawk=VERSION if new else None)


def template_roles(owner, target):
    plan = json.loads(subprocess.check_output(["go", "run", "./dev/repo", "list", "--json"]))
    require(any(t["id"] == target and t.get("postgres") is True for t in plan["targets"]),
            "Command has no verified database selection")
    return sorted({t["role"] for t in plan["targets"]
                   if t["id"].partition("/")[0] == owner and t.get("postgres")})


def package(target, image, dest, *, roles=None, expected_revision=None):
    owner, sep, command = target.partition("/")
    require(sep and re.fullmatch(TARGET, owner) and re.fullmatch(r"[a-z][a-z0-9-]*", command)
            and re.fullmatch(r"sha256:[a-f0-9]{64}", image), "Invalid release subject")
    require(not git("status", "--porcelain", "--untracked-files=all"), "Use a clean committed checkout")
    revision = git("rev-parse", "HEAD").decode().strip()
    require(re.fullmatch(r"[a-f0-9]{40}", revision), "Expected a SHA-1 release revision")
    if roles is None:
        roles = template_roles(owner, target)
    else:
        require(expected_revision == revision, "Release revision differs from HEAD")
    root = Path("services", owner)
    checked = check(None, (str(root),))
    require(str(root) in checked["owners"], f"{root}: missing committed migrations")
    files = checked["owners"][str(root)]
    profile = checked["profiles"][str(root)]
    require(roles == profile["roles"], "Database logins disagree with owner commands")
    verify = root / "verify.sql"
    check_sql = verify.read_bytes() if verify.is_file() and not verify.is_symlink() else b""
    require(check_sql and git("ls-tree", revision, "--", str(verify)) and
            check_sql == git("show", f"{revision}:{verify}") and parse(squawk(), verify.absolute()) == ["SELECT"],
            "Expected one committed verification SELECT")
    destination = Path(dest).absolute()
    require(not destination.exists() and not destination.is_symlink(), "Use a new bundle directory")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as scratch:
        stage = Path(scratch, "bundle")
        (stage / root / "migrations").mkdir(parents=True)
        (stage / verify).write_bytes(check_sql)
        for entry in files:
            file = root / "migrations" / entry["name"]
            data = git("show", f"{revision}:{file}")
            require(digest(data) == entry["sha256"], "Migration changed during packaging")
            (stage / file).write_bytes(data)
        binary = stage / "migrate"
        subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-buildvcs=false", "-pgo=off",
                        "-o", binary, "./dev/migrate"], check=True,
                       env=os.environ | dict(GOOS="linux", GOARCH="amd64", GOAMD64="v1", CGO_ENABLED="0",
                                             GOWORK="off", GOENV="off", GOFLAGS="", GOTOOLCHAIN="local"))
        binary.chmod(0o555)
        manifest = dict(owner=owner, target=target, revision=revision, image=image,
                        binary=digest(binary.read_bytes()), check=digest(check_sql), files=files, **profile)
        raw = (json.dumps(manifest, sort_keys=True, indent=2) + "\n").encode()
        (stage / "manifest.json").write_bytes(raw)
        require(git("rev-parse", "HEAD").decode().strip() == revision and
                not git("status", "--porcelain", "--untracked-files=all"), "Inputs changed during packaging")
        stage.rename(destination)
        print(digest(raw))


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "check":
        print(json.dumps(check(sys.argv[2])))
    elif len(sys.argv) == 5 and sys.argv[1] == "package":
        package(*sys.argv[2:])
    elif len(sys.argv) == 7 and sys.argv[1] == "package-product":
        target, roles, revision, image, dest = sys.argv[2:]
        package(target, image, dest, roles=roles.split(","), expected_revision=revision)
    elif len(sys.argv) == 2 and sys.argv[1] == "tools":
        squawk()
    else:
        raise SystemExit("use check BASE, package TARGET DIGEST DEST, "
                         "package-product TARGET ROLES REVISION DIGEST DEST or tools")
