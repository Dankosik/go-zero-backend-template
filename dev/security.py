"""Repository scans. Only successful, fully parsed reports may authorize the next step."""

import hashlib
import json
import os
import re
import signal
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import tomllib
import traceback
import zipfile
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

LINUX = dict(GOOS="linux", GOARCH="amd64", GOAMD64="v1", CGO_ENABLED="0")
POLICY = Path("dev/policy/exceptions.json")
SEVERITIES = ("Negligible", "Low", "Medium", "High", "Critical", "Unknown")
GO_DB = "https://vuln.go.dev/vulndb.zip"
OSV_DB = "https://osv-vulnerabilities.storage.googleapis.com/Go/all.zip"


def require(condition, reason):
    if not condition:
        raise SystemExit("security blocked: " + reason)


def digest(path):
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


def unique(pairs):
    data = dict(pairs)
    require(len(data) == len(pairs), "duplicate JSON key")
    return data


def read(path):
    return json.loads(path.read_bytes(), object_pairs_hook=unique)


def write(path, data):
    with path.open("x") as stream:
        json.dump(data, stream, sort_keys=True, indent=2)
        stream.write("\n")


def now():
    return datetime.now(UTC)


def fresh(value, hours):
    require(timedelta() <= now() - datetime.fromisoformat(value) <= timedelta(hours=hours),
            "expired or future database timestamp")


def command(*args, env=None, exits=(0,)):
    if args[0] in ("syft", "grype"):
        config = Path(os.environ["REPO_SCRATCH"], "scanner.yaml")
        args = (args[0], "--config", config, *args[1:])
    try:
        process = subprocess.run(args, env=os.environ | (env or {}), check=False,
                                 capture_output=True, timeout=600, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise SystemExit(f"security blocked: {args[0]} {type(exc).__name__}") from None
    require(process.returncode in exits,
            f"{args[0]} exited {process.returncode}, retry from a clean checkout")
    return process


def output(*args, **kwargs):
    return command(*args, **kwargs).stdout.decode().strip()


def source_material(tested):
    tree = command("git", "ls-tree", "-rz", "--full-tree", tested).stdout
    leaves = tree.split(b"\0")
    require(leaves.pop() == b"", "incomplete Git tree listing")
    policy, = [entry for entry in leaves if entry.split(b"\t", 1)[1] == bytes(POLICY)]
    require(policy.startswith(b"100644 blob "), "expected a regular exception file")
    leaves.remove(policy)
    return "sha256:" + hashlib.sha256(b"\0".join(leaves) + b"\0").hexdigest()


def exceptions(data):
    entries = json.loads(data, object_pairs_hook=unique)
    require(isinstance(entries, list), "expected an array of exceptions")
    for item in entries:
        fields = {"id", "aliases", "component", "version", "target", "platform", "subject",
                  "scanner", "severity", "owner", "exposure", "reason", "mitigation",
                  "issue", "approver", "approved", "expires"}
        require(item.keys() == fields and isinstance(item["aliases"], list) and
                item["severity"] in SEVERITIES and
                all(isinstance(item[key], str) and item[key].strip() for key in fields - {"aliases"})
                and re.fullmatch("sha256:[0-9a-f]{64}", item["subject"])
                and item["issue"].startswith("https://"), "invalid exception scope or owner")
        approved, expires = map(datetime.fromisoformat, (item["approved"], item["expires"]))
        limit = 72 if item["severity"] in ("Critical", "Unknown") else 14 * 24
        require(approved <= now() < expires and expires - approved <= timedelta(hours=limit),
                "expired or invalid risk acceptance")
    return entries


def finding(report, *, scanner, target, platform, subject, advisory, component, version,
            severity="Unknown", aliases=(), block=True, **details):
    scope = dict(scanner=scanner, target=target, platform=platform, subject=subject, id=advisory,
                 aliases=sorted(set(aliases) - {advisory}), component=component, version=version,
                 severity=severity)
    require(all(scope[k] for k in scope if k != "aliases"), "unattributed vulnerability")
    accepted = [n for n, item in enumerate(report["policy"])
                if all(item[k] == v for k, v in scope.items())]
    require(len(accepted) <= 1, "duplicate exceptions")
    decision = "accepted" if accepted else "block" if block else "review"
    report["findings"].append(scope | details | dict(decision=decision, exceptions=accepted))


def secrets(scope, directory, history=None, archives=False):
    with tempfile.TemporaryDirectory() as temp:
        config = Path(temp, "config.toml")
        config.write_text("[extend]\nuseDefault=true\n")
        ignore = Path(temp, ".gitleaksignore")
        ignore.touch()
        options = ["git", "--log-opts", history + " --full-history -m"] if history else ["dir"]
        if archives:
            options.extend(["--max-archive-depth", "4"])
        process = command("gitleaks", *options, "--no-banner", "--redact", "--ignore-gitleaks-allow",
                          "--config", config, "--gitleaks-ignore-path", ignore, "--report-format",
                          "json", "--report-path", "-", directory, exits=(0, 1))
        leaks = json.loads(process.stdout, object_pairs_hook=unique)
        require(isinstance(leaks, list), "invalid Gitleaks response")
        for leak in leaks:
            rule = leak["RuleID"]
            require(re.fullmatch(r"[a-z0-9-]+", rule), "unexpected Gitleaks rule")
            location = hashlib.sha256(leak["File"].encode()).hexdigest()[:16]
            print(f"{scope}: {rule} file-sha256-prefix={location} line={int(leak['StartLine'])}",
                  file=sys.stderr)
        require(not leaks and not process.returncode, "possible secret in " + scope)


def download(url, path):
    path.parent.mkdir(exist_ok=True, parents=True)
    command("curl", "-q", "--fail", "--silent", "--show-error", "--proto", "=https",
            "--location", "--max-filesize", str(64 << 20), "--max-time", "120", "--retry", "2",
            "--output", path, url)
    return dict(source=url, synced=now().isoformat(), digest=digest(path))


def check_archive(database, pattern):
    files = database.infolist()
    require(0 < len(files) <= 100_000 and len(set(database.namelist())) == len(files)
            and all(re.fullmatch(pattern, item.filename) and 0 < item.file_size <= 16 << 20
                    for item in files) and sum(item.file_size for item in files) <= 256 << 20,
            "unexpected database archive layout or size")


def go_database(scratch):
    record = scratch / "go-database.json"
    archive = scratch / "vulndb.zip"
    if not record.exists():
        write(record, download(GO_DB, archive))
    snapshot = read(record)
    fresh(snapshot["synced"], 6)
    require(snapshot["source"] == GO_DB and digest(archive) == snapshot["digest"],
            "Go database snapshot changed")
    with zipfile.ZipFile(archive) as database:
        check_archive(database, r"(index/(db|modules|vulns)|ID/GO-[0-9]+-[0-9]+)\.json")
        require({"index/db.json", "index/modules.json", "index/vulns.json"} < set(database.namelist()),
                "incomplete Go database")
        database.extractall(scratch / "go")
    modified = read(scratch / "go/index/db.json")["modified"]
    require(datetime.fromisoformat(modified) <= now(), "future Go database modification time")
    return snapshot | dict(modified=modified)


def events(text):
    decoder = json.JSONDecoder(object_pairs_hook=unique)
    pos = 0
    while pos < len(text):
        entry, pos = decoder.raw_decode(text, pos)
        key, = entry.keys()
        require(key in ("config", "progress", "SBOM", "osv", "finding"), "unknown Go scan message")
        yield key, entry[key]
        while pos < len(text) and text[pos].isspace():
            pos += 1


def go_scan(report, scratch, name, path, profile, *, binary=False, tests=False):
    mode = "binary" if binary else "source"
    platform = profile["GOOS"] + "/" + profile["GOARCH"]
    database = (scratch / "go").as_uri()
    print(f"govulncheck {mode} {name} {platform}", flush=True)
    args = ["govulncheck", "-db", database, "-format=json", "-scan=symbol", "-mode=" + mode]
    if tests:
        args.append("-test")
    if path == "tool":
        args = ["go", "-C", "dev/tools", "tool", *args]
    messages = list(events(output(*args, path, env=profile)))
    config, = [v for k, v in messages if k == "config"]
    inventory, = [v for k, v in messages if k == "SBOM"]
    require(config["protocol_version"] == "v1.0.0" and config["scanner_name"] == "govulncheck"
            and config["scanner_version"] == "v" + report["versions"]["govulncheck"]
            and config["db"] == database
            and config["db_last_modified"] == report["go_db"]["modified"]
            and config["scan_level"] == "symbol" and config["scan_mode"] == mode,
            "unexpected Go scan configuration")
    info = json.loads(output("go", "version", "-m", "-json", path)) if binary else None
    if path == "tool":
        roots = output("go", "-C", "dev/tools", "list", "-mod=readonly", "tool", env=profile).splitlines()
        require(len(roots) == 4 and sorted(inventory["roots"]) == sorted(roots),
                "Go scan missed declared tools")
        root = path
    else:
        root = info["Main"]["Path"] if binary else output("go", "list", "-mod=readonly", path, env=profile)
        require(root in inventory["roots"], "Go scan missed " + name)
    require(inventory["modules"] and
            inventory["go_version"] == output("go", "env", "GOVERSION"), "Go scan missed " + name)
    subject = digest(Path(path)) if binary else report["tested"]
    report["go"].append(dict(mode=mode, target=name, subject=subject, profile=profile, tests=tests,
                             root=root, roots=inventory["roots"], version=inventory["go_version"],
                             modules=len(inventory["modules"])))
    if binary and "/" in name:
        report["go"][-1]["dependencies"] = info.get("Deps", [])
    advisories = {v["id"]: v for k, v in messages if k == "osv"}
    matches = {}
    for kind, event in messages:
        if kind == "finding":
            frame = event["trace"][0]
            key = event["osv"], frame["module"], frame["version"]
            matches[key] = matches.get(key, False) or bool(frame.get("function"))
    for (advisory, module, version), symbol in matches.items():
        finding(report, scanner="govulncheck", target=name, platform=platform,
                subject=subject if binary else report["material"],
                advisory=advisory, aliases=advisories[advisory].get("aliases", []),
                component=module, version=version, mode=mode, symbol=symbol, block=symbol)
    return info


def osv(report, scratch):
    cache = scratch / "osv"
    archive = cache / "osv-scalibr/Go/all.zip"
    report["osv_db"] = download(OSV_DB, archive)
    with zipfile.ZipFile(archive) as database:
        check_archive(database, r"[a-zA-Z0-9_-]+\.json")
        require(any(name.startswith("GO-") for name in database.namelist())
                and database.testzip() is None, "invalid OSV snapshot")
    manifests = {Path(name).resolve(): name for name in ("go.mod", "dev/tools/go.mod")}
    config = scratch / "osv.toml"
    config.touch(exist_ok=False)
    args = [arg for path in manifests for arg in ("--lockfile", path)]
    result = command("osv-scanner", "scan", "source", "--offline", "--no-call-analysis=go",
                     "--all-packages", "--all-vulns", "--format=json", "--config", config, *args,
                     env={"OSV_SCANNER_LOCAL_DB_CACHE_DIRECTORY": str(cache)}, exits=(0, 1))
    report["manifests"] = {}
    for item in json.loads(result.stdout, object_pairs_hook=unique)["results"]:
        path = Path(item["source"]["path"]).resolve()
        name = manifests.pop(path)
        mod = json.loads(output("go", "mod", "edit", "-json", path))
        expected = {(dep["Path"], dep["Version"].removeprefix("v")) for dep in mod["Require"]}
        packages = item["packages"]
        actual = {(p["package"]["name"], p["package"]["version"]) for p in packages
                  if p["package"]["ecosystem"] == "Go"}
        require(item["source"]["type"] == "lockfile" and expected and actual == expected,
                "OSV inventory mismatch for " + name)
        report["manifests"][name] = dict(digest=digest(path), packages=len(packages))
        for package in packages:
            for issue in package.get("vulnerabilities", []):
                finding(report, scanner="osv-scanner", target=name, platform="Go", subject=digest(path),
                        advisory=issue["id"], aliases=issue.get("aliases", []),
                        component=package["package"]["name"], version=package["package"]["version"])
    require(not manifests and (not result.returncode or report["findings"]), "incomplete OSV scan")


def scan_checkout(folder, revision, previous=None):
    inputs = read(folder / "inputs.json")
    tested, base, head = inputs["tested"], inputs["base"], inputs.get("head")
    require(tested == revision
            and output("git", "rev-parse", "--is-shallow-repository") == "false",
            "expected complete history at the tested commit")
    require(all(re.fullmatch("[a-f0-9]{40}", sha) for sha in [tested, base or tested, head or tested]),
            "invalid commit in scan range")
    history = f"{base}..{head or tested}" if base else tested
    require(output("git", "rev-list", "--count", history) != "0", "empty commit range")
    require(not Path(".gitleaksignore").exists(), "unexpected local Gitleaks exclusions")
    identity = hashlib.sha256(json.dumps([os.environ.get("REPO_SCRATCH"), inputs, history],
                                         sort_keys=True).encode()).hexdigest()
    if previous is None:
        secrets("commits", ".", history)
    else:
        require(os.environ.get("REPO_SCRATCH") and previous == identity,
                "checkout scan belongs to a different attempt or history")
    secrets("checkout", ".")
    return history, identity


def notices(report, folder, name, package):
    destination = folder / "notices" / name
    proc = command("go-licenses", "save", "--save_path", destination, package,
                   env=LINUX | {"GOROOT": output("go", "env", "GOROOT")})
    libraries = re.findall(r'"([^"\n]+)" contains non-Go code', proc.stderr.decode())
    files = [p for p in destination.rglob("*") if p.is_file()]
    require(files and not any(p.is_symlink() for p in files), "incomplete license notices")
    report["notices"][name] = dict(files=len(files), non_go_review=libraries,
                                   digests={p.relative_to(folder).as_posix(): digest(p) for p in files})


def source(report, folder, scratch, previous):
    history, _ = scan_checkout(folder, report["tested"], previous)
    generators = ("goctl", "protoc-gen-go", "protoc-gen-go-grpc")
    tools = {name: Path(".tools/bin", name) for name in (*generators, "govulncheck")}
    for name, exe in tools.items():
        require(exe.is_file() and exe.samefile(shutil.which(name) or "."),
                f"expected project tool {name}, run just tools and just audit-tools before just security")
    checked = command("go", "run", "./dev/generator", "verify-tools", *tools, exits=(0, 1))
    if checked.returncode:
        target = next((name for name in tools if checked.stderr.startswith((name + ":").encode())), "Go tool")
        raise SystemExit(f"security blocked: {target} verification failed, run just tools and just audit-tools "
                         "then retry just security")
    report.update(history=history, go_db=go_database(scratch), notices={})
    osv(report, scratch)
    plan = read(folder / "plan.json")
    native = json.loads(output("go", "env", "-json", "GOOS", "GOARCH", "CGO_ENABLED"))
    require(plan["tools"] and plan["targets"], "empty Go scan plan")
    for tool in plan["tools"]:
        go_scan(report, scratch, tool, "./" + tool, native, tests=True)
    if "dev/migrate" in plan["tools"]:
        name, package = "_tools/dev/migrate", "./dev/migrate"
        binary = scratch / "migration-linux-amd64"
        command("go", "build", "-mod=readonly", "-trimpath", "-buildvcs=false", "-pgo=off",
                "-o", binary, package, env=LINUX)
        info = go_scan(report, scratch, name, binary, LINUX, binary=True)
        require(info["Path"] == output("go", "list", "-mod=readonly", package, env=LINUX),
                "migration scan did not cover the expected command")
        notices(report, folder, name, package)
    go_scan(report, scratch, "dev/tools", "tool", native)
    for name in generators:
        go_scan(report, scratch, name, tools[name], native, binary=True)
    for target in plan["targets"]:
        name, package = target["id"], target["package"]
        require(re.fullmatch(r"[a-z0-9_-]+/[a-z0-9_-]+", name) and package.startswith("./services/"),
                "unexpected deployable")
        go_scan(report, scratch, name, package, LINUX)
        notices(report, folder, name, package)
    targets = [t["id"] for t in plan["targets"]]
    required = Counter(("source", t) for t in plan["tools"] + ["dev/tools"] + targets)
    required.update(("binary", t) for t in generators)
    if "dev/migrate" in plan["tools"]:
        required["binary", "_tools/dev/migrate"] += 1
        targets.append("_tools/dev/migrate")
    require(Counter((s["mode"], s["target"]) for s in report["go"]) == required
            and set(targets) == report["notices"].keys(), "incomplete source scans or notices")


def layer_scan(folder, report, name):
    def blob(ref):
        require(re.fullmatch("sha256:[0-9a-f]{64}", ref), "invalid image digest")
        path = folder / "oci/blobs/sha256" / ref[7:]
        require(digest(path) == ref, "invalid OCI object")
        return path

    image = read(blob(report["manifest"]))
    config = blob(image["config"]["digest"])
    runtime = read(config)["config"]
    require(runtime["Labels"].pop("org.opencontainers.image.revision") == report["tested"],
            "image revision differs from tested checkout")
    with tempfile.TemporaryDirectory() as temp:
        dest = Path(temp)
        shutil.copyfile(config, dest / "config.json")
        require(image["layers"], "missing image layers")
        for i, layer in enumerate(image["layers"]):
            require(layer["mediaType"].endswith("tar+gzip"), "unsupported layer compression")
            archive = dest / f"{i}.tar.gz"
            shutil.copyfile(blob(layer["digest"]), archive)
        with tarfile.open(archive, "r|gz") as layer:
            app = layer.next()
            require(app and app.isfile() and app.name == "app" and app.uid == app.gid == 0
                    and app.mode == 0o555 and not app.pax_headers
                    and app.size == Path(os.environ["REPO_IMAGE_APP"]).stat().st_size,
                    "unexpected application layer")
            with layer.extractfile(app) as stream:
                binary = "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()
            require(binary == report["go"][0]["subject"] and layer.next() is None,
                    "final layer must contain only the scanned binary")
        secrets("image layers", dest, archives=True)
    scope = dict(material=report["material"], target=name, binary=binary, runtime=runtime,
                 base=[layer["digest"] for layer in image["layers"][:-1]])
    data = json.dumps(scope, sort_keys=True, separators=(",", ":")).encode()
    report.update(layers=len(image["layers"]), grype_subject="sha256:" + hashlib.sha256(data).hexdigest())


def inventory(report, folder, reference, binary):
    native = folder / "inventory.syft.json"
    spdx = folder / "sbom.spdx.json"
    env = dict(SYFT_REGISTRY_INSECURE_USE_HTTP="true", SYFT_CHECK_FOR_APP_UPDATE="false",
               SYFT_GOLANG_LOCAL_MOD_CACHE_DIR="/nonexistent/go/pkg/mod",
               SYFT_JAVA_MAVEN_LOCAL_REPOSITORY_DIR="/nonexistent/.m2/repository",
               SYFT_GOLANG_PROXY="direct", SYFT_GOLANG_NO_PROXY="none",
               SYFT_GOLANG_CAPTURE_SYMBOLS="all", SYFT_FORMAT_PRETTY="true")
    command("syft", "scan", "--from", "registry", reference, "-o", "syft-json=" + str(native),
            "-o", "spdx-json=" + str(spdx), env=env)
    data = read(native)
    metadata = data["source"]["metadata"]
    require(data["descriptor"]["name"] == "syft"
            and data["descriptor"]["version"] == report["versions"]["syft"]
            and data["source"]["type"] == "image" and metadata["userInput"] == reference
            and metadata["manifestDigest"] == report["manifest"] and metadata["os"] == "linux"
            and metadata["architecture"] == "amd64", "wrong Syft subject")
    settings = data["descriptor"]["configuration"]["packages"]
    go, java = settings["golang"], settings["java-archive"]
    require(go["local-mod-cache-dir"] == env["SYFT_GOLANG_LOCAL_MOD_CACHE_DIR"]
            and java["maven-localrepository-dir"] == env["SYFT_JAVA_MAVEN_LOCAL_REPOSITORY_DIR"]
            and go["proxies"] == ["direct"] and go["no-proxy"] == ["none"]
            and go["search-local-mod-cache-licenses"] is False and go["search-remote-licenses"] is False
            and java["use-maven-localrepository"] is False, "unexpected host settings in Syft inventory")
    distro = data["distro"]
    require(distro["id"] == "debian" and distro["versionID"].split(".")[0] == "13",
            "unrecognized runtime distribution")
    components = data["artifacts"]
    app, = [file for file in data["files"] if file["location"]["path"] == "/app"]
    require(any(d["algorithm"] == "sha256" and "sha256:" + d["value"] == report["go"][0]["subject"]
                for d in app["digests"]), "Syft /app digest differs from the scanned binary")
    packages = [p for p in components if p["type"] == "deb"]
    require(packages and all(p["licenses"] for p in packages), "missing base package licenses")
    expected = {(dep["Path"], dep["Version"]) for dep in binary.get("Deps", [])}
    expected.add(("stdlib", binary["GoVersion"]))
    main = binary["Main"]["Path"]
    actual = {(p["name"], p["version"]) for p in components if p["type"] == "go-module"
              and any(loc["path"] == "/app" for loc in p["locations"])}
    require(any(name == main for name, _ in actual) and expected <= actual,
            "Syft missed Go modules in /app")
    observed = Counter((p["name"], p["versionInfo"]) for p in read(spdx)["packages"])
    require((reference.split("@")[0], report["manifest"]) in observed and
            Counter((p["name"], p["version"]) for p in components) <= observed,
            "inconsistent SPDX inventory")
    report.update(inventory=digest(native), spdx=digest(spdx), packages=len(components),
                  distro=distro["id"] + ":" + distro["versionID"])
    return native


def grype_database(scratch):
    cache = scratch / "grype"
    env = dict(GRYPE_DB_CACHE_DIR=str(cache), GRYPE_DB_VALIDATE_BY_HASH_ON_START="true",
               GRYPE_DB_VALIDATE_AGE="true", GRYPE_DB_MAX_ALLOWED_BUILT_AGE="48h",
               GRYPE_CHECK_FOR_APP_UPDATE="false")
    receipt = scratch / "grype-database.json"
    if not receipt.exists():
        start = time.monotonic()
        require(not cache.exists(), "unexpected Grype cache before synchronization")
        seed = Path(os.environ.get("REPO_GRYPE_SEED") or scratch / "database")
        if seed.exists():
            print("Copying this runner's Grype database", flush=True)
            shutil.copytree(seed / "grype", cache)
            shutil.copyfile(seed / receipt.name, receipt)
        else:
            print("Downloading Grype database", flush=True)
            command("grype", "db", "update", env=env | dict(GRYPE_DB_REQUIRE_UPDATE_CHECK="true"))
        snapshot = json.loads(output("grype", "db", "status", "-o", "json", env=env))
        require(snapshot["valid"] is True, "invalid Grype database")
        if not receipt.exists():
            write(receipt, dict(synced=now().isoformat(), source=snapshot["from"]))
            with tempfile.TemporaryDirectory(dir=seed.parent) as staged:
                pending = Path(staged)
                shutil.copytree(cache, pending / "grype")
                shutil.copyfile(receipt, pending / receipt.name)
                pending.rename(seed)
        require(snapshot["from"] == read(receipt)["source"], "different Grype snapshot")
        print(f"Grype database ready in {time.monotonic() - start:.1f}s", flush=True)
    snapshot = read(receipt)
    fresh(snapshot["synced"], 6)
    return env, snapshot


def grype(report, scratch, native, reference, name):
    env, snapshot = grype_database(scratch)
    result = json.loads(output("grype", "sbom:" + str(native), "-o", "json",
                               env=env | dict(GRYPE_DB_AUTO_UPDATE="false")), object_pairs_hook=unique)
    db = result["descriptor"]["db"]
    status = db["status"]
    source = urlsplit(status["from"])
    checksum, = parse_qs(source.query)["checksum"]
    require(status["valid"] is True and status["from"] == snapshot["source"]
            and status["schemaVersion"].startswith("v6.")
            and source.scheme == "https" and source.netloc == "grype.anchore.io"
            and re.fullmatch(r"sha256:[0-9a-f]{64}", checksum), "untrusted Grype database")
    fresh(status["built"], 48)
    metadata = result["source"]["target"]
    require(result["descriptor"]["name"] == "grype"
            and result["descriptor"]["version"] == report["versions"]["grype"]
            and metadata["userInput"] == reference and metadata["manifestDigest"] == report["manifest"]
            and digest(native) == report["inventory"] and not result.get("ignoredMatches")
            and isinstance(result["matches"], list), "wrong or incomplete Grype inventory")
    report["grype_db"] = dict(synced=snapshot["synced"], source=source._replace(query="").geturl(),
                              digest=checksum, built=status["built"], schema=status["schemaVersion"],
                              providers=db["providers"])
    for match in result["matches"]:
        artifact, vuln = match["artifact"], match["vulnerability"]
        severity = vuln["severity"]
        require(severity in SEVERITIES, "unrecognized Grype severity")
        related = match["relatedVulnerabilities"] or []
        exploited = any(v.get("knownExploited") for v in [vuln, *related])
        finding(report, scanner="grype", target=name, platform="linux/amd64", subject=report["grype_subject"],
                advisory=vuln["id"], aliases=[v["id"] for v in related],
                component=artifact["name"], version=artifact["version"], severity=severity,
                namespace=vuln["namespace"], exploited=exploited,
                block=exploited or severity not in ("Negligible", "Low", "Medium"))


def image(report, folder, scratch, reference):
    require(re.fullmatch(r"127\.0\.0\.1:[0-9]{1,5}/[a-z0-9_./-]+@sha256:[0-9a-f]{64}", reference),
            "image scan requires a loopback registry and a manifest digest")
    name = folder.parent.name + "/" + folder.name
    manifest = reference.split("@")[1]
    (scratch / "scanner.yaml").write_text("{}\n")
    report.update(manifest=manifest, go_db=go_database(scratch))
    binary = go_scan(report, scratch, name, os.environ["REPO_IMAGE_APP"], LINUX, binary=True)
    layer_scan(folder, report, name)
    native = inventory(report, folder, reference, binary)
    grype(report, scratch, native, reference, name)


def main(action, *args):
    os.umask(0o077)
    os.environ.update(GOENV="off", GOWORK="off", GOTOOLCHAIN="local", GOFLAGS="")
    require((action in ("source", "reports", "checkout", "database", "lockfiles") and len(args) == 1) or
            (action in ("source-after-checkout", "image") and len(args) == 2),
            "expected source, reports, checkout, database, lockfiles or image REF")
    folder = Path(args[-1])
    require(folder.is_absolute() and folder.is_dir(), "expected an absolute report directory")
    for key in list(os.environ):
        if key.startswith(("GRYPE_", "SYFT_", "GITLEAKS_", "OSV_SCANNER_")):
            del os.environ[key]
    pins = tomllib.loads(Path("mise.toml").read_text())["tools"]
    require(output("gitleaks", "version") == pins["gitleaks"], "unexpected Gitleaks version")
    if action == "reports":
        secrets("evidence", folder, archives=True)
        return
    if action == "checkout":
        _, identity = scan_checkout(folder, output("git", "rev-parse", "HEAD"))
        print(identity)
        return
    scratch = Path(os.environ["REPO_SCRATCH"]).resolve()
    if action == "database":
        require(folder.resolve() == scratch, "unexpected database preparation directory")
        signal.signal(signal.SIGTERM, signal.default_int_handler)
        (scratch / "scanner.yaml").write_text("{}\n")
        grype_database(scratch)
        return
    if action == "lockfiles":
        require(output("osv-scanner", "--version").splitlines()[0] ==
                "osv-scanner version: " + pins["osv-scanner"], "unexpected OSV scanner")
        tested = output("git", "rev-parse", "HEAD")
        policy = command("git", "cat-file", "blob", f"{tested}:{POLICY}").stdout
        require(policy == POLICY.read_bytes(), "exception file differs from the tested commit")
        report = dict(policy=exceptions(policy), findings=[], tested=tested,
                      versions={"osv-scanner": pins["osv-scanner"]})
        osv(report, scratch)
        blocked = [f for f in report["findings"] if f["decision"] == "block"]
        report.pop("policy")
        report.update(policy="sha256:" + hashlib.sha256(policy).hexdigest(),
                      status="blocked" if blocked else "pass")
        write(folder / "lockfiles.json", report)
        require(not blocked, f"{len(blocked)} unresolved lockfile findings, review lockfiles.json")
        return
    tested = output("git", "rev-parse", "HEAD")
    policy = command("git", "cat-file", "blob", f"{tested}:{POLICY}").stdout
    require(policy == POLICY.read_bytes(), "exception file differs from the tested commit")
    scanner_version = output("go", "-C", "dev/tools", "list", "-mod=readonly", "-m",
                             "-f", "{{.Version}}", "golang.org/x/vuln")
    report = dict(policy=exceptions(policy), go=[], findings=[], tested=tested,
                  material=source_material(tested),
                  versions={"gitleaks": pins["gitleaks"], "govulncheck": scanner_version.removeprefix("v")})
    if action in ("source", "source-after-checkout"):
        require(output("osv-scanner", "--version").splitlines()[0] ==
                "osv-scanner version: " + pins["osv-scanner"], "unexpected OSV scanner")
        licenses = json.loads(output("go", "version", "-m", "-json", shutil.which("go-licenses")))
        require(licenses["Main"]["Path"] == "github.com/google/go-licenses/v2"
                and licenses["Main"]["Version"] == "v2.0.1", "unexpected go-licenses build")
        report["versions"].update({"osv-scanner": pins["osv-scanner"], "go-licenses": "2.0.1"})
        source(report, folder, scratch, args[0] if action == "source-after-checkout" else None)
    else:
        report["versions"].update(syft=pins["syft"], grype=pins["grype"])
        image(report, folder, scratch, args[0])
    blocked = [f for f in report["findings"] if f["decision"] == "block"]
    report.pop("policy")
    report.update(policy="sha256:" + hashlib.sha256(policy).hexdigest(),
                  status="blocked" if blocked else "pass")
    write(folder / "security.json", report)
    require(not blocked, f"{len(blocked)} unresolved findings, review security.json")


if __name__ == "__main__":
    try:
        main(*sys.argv[1:])
    except (OSError, ValueError, TypeError, KeyError, AttributeError, IndexError,
            subprocess.TimeoutExpired, zipfile.BadZipFile, tarfile.TarError) as exc:
        frame = traceback.extract_tb(exc.__traceback__)[-1]
        sys.exit(f"security blocked: {type(exc).__name__} in {frame.name} at line {frame.lineno}")
