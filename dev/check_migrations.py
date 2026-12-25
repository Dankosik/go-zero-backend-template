"""Check Goose sources and platform SQL schemas without a database."""

import json
import re
import subprocess
import tempfile
from pathlib import Path


def lint(path, work, *, check_goose=True):
    data = path.read_bytes()
    check_input = data if check_goose else b"-- +goose Up\n" + data
    if subprocess.run([work / "migrate", "--check"], check=False, input=check_input).returncode:
        raise SystemExit(f"{path}: unsupported migration source")
    lines = [line.rstrip() for line in data.decode().split("\n")]
    concurrent = "-- +goose NO TRANSACTION" in lines
    if "-- +goose Down" in lines:
        lines = lines[: lines.index("-- +goose Down")]
    up = "\n".join(lines).encode()
    mode = "--no-assume-in-transaction" if concurrent else "--assume-in-transaction"
    result = subprocess.run(
        [
            "squawk",
            "--pg-version=18",
            mode,
            "--include=require-table-schema",
            "--exclude=require-lock-timeout,require-statement-timeout",
            "--reporter",
            "json",
            "--stdin-filepath",
            str(path),
        ],
        check=False,
        input=up,
        stdout=subprocess.PIPE,
    )
    if result.returncode or json.loads(result.stdout):
        raise SystemExit(f"{path}: Squawk failed\n{result.stdout.decode()}")


def parse_sql(path):
    tree = subprocess.run(["squawk", "--debug", "ast", path.resolve()], check=False, stdout=subprocess.PIPE)
    if tree.returncode:
        raise SystemExit(f"{path}: Squawk could not parse SQL")
    kinds = [s["type"] for s in json.loads(tree.stdout)["stmts"]]
    if not kinds:
        raise SystemExit(f"{path}: expected at least one SQL statement")


def main():
    directories = sorted(Path("examples").rglob("migrations"))
    if not directories:
        raise SystemExit("No example migrations found")
    directories.extend(sorted(Path("tests/fixtures").rglob("migrations")))
    checked = set()
    with tempfile.TemporaryDirectory() as temp:
        work = Path(temp).resolve()
        subprocess.run(["go", "build", "-o", work / "migrate", "./examples/invitations/cmd/migrate"], check=True)
        for directory in directories:
            if directory.is_symlink() or not directory.is_dir():
                raise SystemExit(f"Expected a migration directory: {directory}")
            previous = 0
            for path in sorted(directory.iterdir()):
                match = re.fullmatch(r"([0-9]{5})_[a-z][a-z0-9_]*\.sql", path.name)
                if not match or int(match[1]) <= previous or not path.is_file() or path.is_symlink():
                    raise SystemExit(f"Invalid migration name, version or file type: {path}")
                previous = int(match[1])
                lint(path, work)
                checked.add(path.resolve())
            if not previous:
                raise SystemExit(f"No migrations in {directory}")
        for root in (Path("internal/platform"), Path("examples")):
            for path in sorted(root.rglob("*.sql")):
                if path.is_symlink() or not path.is_file() or path.resolve() in checked:
                    continue
                if path.name in ("verify.sql", "grants.sql"):
                    continue
                has_goose = "-- +goose Up" in path.read_text()
                if root == Path("examples") and not has_goose:
                    continue
                lint(path, work, check_goose=has_goose)
                checked.add(path.resolve())
        for root in (Path("examples"), Path("internal/platform"), Path("tests")):
            for path in sorted(root.rglob("*.sql")):
                resolved = path.resolve()
                if path.is_symlink() or not path.is_file() or resolved in checked:
                    continue
                parse_sql(path)
                checked.add(resolved)


if __name__ == "__main__":
    main()
