"""Rehearse refusal on a disposable copy of a sealed candidate."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def verify(folder, *, altered=None):
    result = subprocess.run([sys.executable, "-IB", "dev/evidence.py", "verify", folder],
                            capture_output=True, text=True, timeout=180)
    if altered is None:
        if result.returncode:
            raise SystemExit(result.stderr)
        print(result.stdout.strip(), flush=True)
    elif result.returncode != 1 or not result.stderr.startswith("release: "):
        raise SystemExit(f"Expected refusal for {altered}")
    else:
        print(f"Refused {altered}", flush=True)


def exercise(folder):
    def challenge(name, path, replacement=None):
        original = path.read_bytes()
        path.unlink()
        if replacement is not None:
            path.write_bytes(replacement)
        verify(folder, altered=name)
        path.write_bytes(original)

    subject = json.loads((folder / "release.json").read_bytes())["subject"]
    directory = folder / "images" / subject
    image = directory / "image.json"
    record = json.loads(image.read_bytes())
    record["digest"] = record["manifest"]
    challenge("manifest substituted for index", image, json.dumps(record).encode())
    smoke = directory / "smoke.json"
    challenge("missing smoke", smoke)
    evidence = json.loads(smoke.read_bytes())
    if evidence.get("mode") == "durable":
        ticks = ["ticks" if check == "durable-effect" else check for check in evidence["checks"]]
        challenge("ticker evidence for durable work", smoke, json.dumps(dict(evidence, checks=ticks)).encode())
        challenge("swapped role", smoke, json.dumps(dict(evidence, role="app")).encode())
    checks = folder / "checks.json"
    results = json.loads(checks.read_bytes())
    results["tests"][0]["status"] = "skip"
    challenge("skipped test", checks, json.dumps(results).encode())
    challenge("missing SBOM", directory / "sbom.spdx.json")
    challenge("missing signature", directory / "index.bundle")
    challenge("missing recovery", folder / "recovery.md")
    executables = [subject]
    migration = directory / "migration"
    if migration.exists():
        executables.append("_tools/dev/migrate")
        sql = next(migration.glob("services/*/migrations/*.sql"))
        challenge("changed SQL", sql, sql.read_bytes() + b"\n")
        manifest = migration / "manifest.json"
        data = json.loads(manifest.read_bytes())
        data["roles"] = []
        challenge("changed migration profile", manifest, json.dumps(data).encode())
    for executable in executables:
        notices = folder / "notices" / executable
        challenge(f"missing notice for {executable}", next(notices.rglob("LICENSE*")))
        source = notices / "github.com/riverqueue"
        if source.exists():
            challenge(f"missing River source for {executable}", next(source.rglob("*.go")))
    verify(folder)


if __name__ == "__main__":
    candidate = Path(sys.argv[1]).absolute()
    verify(candidate)
    with tempfile.TemporaryDirectory() as work:
        exercise(shutil.copytree(candidate, Path(work) / "copy"))
