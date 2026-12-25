"""Check Goose sources and platform SQL schemas without a database."""

import json
import os
import re
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def squawk_lint(path, data):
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


def check_migrate_batch(work, batch):
    subprocess.run(["go", "build", "-o", work / "migrate", "./examples/invitations/cmd/migrate"], check=True)
    staged = work / "inputs"
    staged.mkdir()
    args = []
    for index, (path, data, check_goose) in enumerate(batch):
        if check_goose:
            args.append(str(path))
        else:
            temp_path = staged / f"{index:04d}_{path.name}"
            temp_path.write_bytes(b"-- +goose Up\n" + data)
            args.append(str(temp_path))
    result = subprocess.run([work / "migrate", "--check", *args], check=False, stderr=subprocess.PIPE, text=True)
    if result.returncode:
        raise SystemExit(f"Unsupported migration source:\n{result.stderr.strip()}")


def main():
    directories = sorted(Path("examples").rglob("migrations"))
    if not directories:
        raise SystemExit("No example migrations found")
    directories.extend(sorted(Path("tests/fixtures").rglob("migrations")))
    checked = set()
    to_lint = []
    to_parse = []
    for directory in directories:
        if directory.is_symlink() or not directory.is_dir():
            raise SystemExit(f"Expected a migration directory: {directory}")
        previous = 0
        for path in sorted(directory.iterdir()):
            match = re.fullmatch(r"([0-9]{5})_[a-z][a-z0-9_]*\.sql", path.name)
            if not match or int(match[1]) <= previous or not path.is_file() or path.is_symlink():
                raise SystemExit(f"Invalid migration name, version or file type: {path}")
            previous = int(match[1])
            to_lint.append((path, path.read_bytes(), True))
            checked.add(path.resolve())
        if not previous:
            raise SystemExit(f"No migrations in {directory}")
    for root in (Path("internal/platform"), Path("examples")):
        for path in sorted(root.rglob("*.sql")):
            if path.is_symlink() or not path.is_file() or path.resolve() in checked:
                continue
            if path.name in ("verify.sql", "grants.sql"):
                continue
            data = path.read_bytes()
            has_goose = b"-- +goose Up" in data
            if root == Path("examples") and not has_goose:
                continue
            to_lint.append((path, data, has_goose))
            checked.add(path.resolve())
    for root in (Path("examples"), Path("internal/platform"), Path("tests")):
        for path in sorted(root.rglob("*.sql")):
            resolved = path.resolve()
            if path.is_symlink() or not path.is_file() or resolved in checked:
                continue
            to_parse.append(path)
            checked.add(resolved)

    with tempfile.TemporaryDirectory() as temp:
        work = Path(temp).resolve()
        workers = max(2, min(8, os.cpu_count() or 4))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(check_migrate_batch, work, to_lint)]
            futures.extend(pool.submit(squawk_lint, path, data) for path, data, _ in to_lint)
            futures.extend(pool.submit(parse_sql, path) for path in to_parse)
            for future in futures:
                future.result()


if __name__ == "__main__":
    main()
