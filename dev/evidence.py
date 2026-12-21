"""Reconcile local build, scan and runtime observations with the tested checkout."""

import base64
import gzip
import hashlib
import io
import json
import re
import stat
import subprocess
import sys
import tarfile
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import verify

ROOT = Path(__file__).resolve().parents[1]
DIGEST = r"sha256:[0-9a-f]{64}"
INDEX = "application/vnd.oci.image.index.v1+json"
MANIFEST = "application/vnd.oci.image.manifest.v1+json"
PREDICATE = "https://slsa.dev/provenance/v1"
PLATFORM = "linux/amd64"
MIB = 1024 * 1024
PROBE_MARKER = b"smoke-sensitive-probe"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def read(path):
    require(path.stat().st_size <= 64 * MIB, f"{path}: metadata too large")
    obj = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=verify.unique)
    require(isinstance(obj, dict), f"{path}: expected object")
    return obj


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def inventory(root):
    require(root.is_dir() and not root.is_symlink(), "expected an evidence directory")
    files = {}
    total = 0

    def visit(directory):
        nonlocal total
        for path in directory.iterdir():
            name = path.relative_to(root).as_posix()
            require(len(path.relative_to(root).parts) <= 64 and
                    not re.search(r"[\x00-\x1f\\:]", name), f"unsafe path {name!r}")
            info = path.lstat()
            if stat.S_ISDIR(info.st_mode):
                visit(path)
                continue
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, f"unsafe file {name}")
            total += info.st_size
            require(total <= 4 * 1024 * MIB and len(files) < 100000 and
                    (info.st_size <= 64 * MIB or "/oci/blobs/sha256/" in name), "evidence too large")
            checksum = hashlib.sha256()
            with path.open("rb") as stream:
                overlap = b""
                while chunk := stream.read(MIB):
                    require(PROBE_MARKER not in overlap + chunk, "sensitive smoke marker in evidence")
                    checksum.update(chunk)
                    overlap = chunk[1 - len(PROBE_MARKER):]
            files[name] = "sha256:" + checksum.hexdigest()

    visit(root)
    return files


def verify_graph(directory, image):
    layout = directory / "oci"
    require(read(layout / "oci-layout") == {"imageLayoutVersion": "1.0.0"}, "invalid layout")
    blobs = set()

    def blob(desc, media):
        value = desc["digest"]
        require(desc["mediaType"] == media and "urls" not in desc and
                re.fullmatch(DIGEST, value), "invalid OCI descriptor")
        path = layout / "blobs/sha256" / value[7:]
        require(type(desc["size"]) is int and desc["size"] == path.stat().st_size,
                f"{path}: descriptor size mismatch")
        if "data" in desc:
            require(desc["data"] == "e30=" and value == digest(b"{}"), "unexpected inline data")
        blobs.add(value[7:])
        return path

    def document(desc, media):
        obj = read(blob(desc, media))
        require(obj["schemaVersion"] == 2 and obj["mediaType"] == media, "invalid OCI document")
        return obj

    wrapper = read(layout / "index.json")
    root, = wrapper["manifests"]
    require(wrapper["schemaVersion"] == 2 and wrapper.get("mediaType", INDEX) == INDEX and
            root["annotations"]["org.opencontainers.image.ref.name"] == "tested" and
            root["digest"] == image["digest"], "wrong image index")
    index = document(root, INDEX)
    runtime, proof = sorted(index["manifests"], key=lambda d: d["platform"]["os"])
    require(runtime["platform"] == {"os": "linux", "architecture": "amd64"} and
            runtime["digest"] == image["manifest"] and image["platform"] == PLATFORM,
            "unexpected executable manifest")
    manifest = document(runtime, MANIFEST)
    config = read(blob(manifest["config"], "application/vnd.oci.image.config.v1+json"))
    app = config["config"]
    require(manifest["config"]["digest"] == image["config"] and
            config["os"] == "linux" and config["architecture"] == "amd64" and
            config["rootfs"] == {"type": "layers", "diff_ids": image["rootfs"]} and
            datetime.fromisoformat(config["created"]).timestamp() == image["source_date_epoch"] and
            app["Labels"]["org.opencontainers.image.revision"] == image["revision"] and
            app["User"] == "65532:65532" and app["Entrypoint"] == ["/app"] and
            app["Cmd"] == ["-f", "/config/service.yaml"], "runtime configuration mismatch")

    layer = None
    for desc, diff_id in zip(manifest["layers"], image["rootfs"], strict=True):
        with gzip.open(blob(desc, "application/vnd.oci.image.layer.v1.tar+gzip")) as archive:
            layer = archive.read(128 * MIB + 1)
        require(len(layer) <= 128 * MIB and digest(layer) == diff_id, "rootfs layer mismatch")
    require(layer, "missing application layer")
    with tarfile.open(fileobj=io.BytesIO(layer), mode="r:") as archive:
        entry = archive.next()
        require(entry and entry.name == "app" and entry.isfile() and entry.uid == entry.gid == 0
                and entry.mode == 0o555 and archive.next() is None, "invalid application layer")
        with archive.extractfile(entry) as binary:
            require(hashlib.file_digest(binary, "sha256").hexdigest() == image["binary_sha256"],
                    "application digest mismatch")

    annotations = proof["annotations"]
    require(proof["platform"] == {"os": "unknown", "architecture": "unknown"} and
            annotations["vnd.docker.reference.type"] == "attestation-manifest" and
            annotations["vnd.docker.reference.digest"] == image["manifest"], "wrong attestation")
    evidence = document(proof, MANIFEST)
    require(evidence["artifactType"] == "application/vnd.docker.attestation.manifest.v1+json" and
            evidence["subject"]["digest"] == image["manifest"] and
            blob(evidence["subject"], MANIFEST) == blob(runtime, MANIFEST) and
            read(blob(evidence["config"], "application/vnd.oci.empty.v1+json")) == {},
            "wrong attestation subject")
    provenance, = evidence["layers"]
    statement = read(blob(provenance, "application/vnd.in-toto+json"))
    subject, = statement["subject"]
    definition = statement["predicate"]["buildDefinition"]
    require(provenance["annotations"]["in-toto.io/predicate-type"] == PREDICATE and
            statement["_type"] == "https://in-toto.io/Statement/v1" and
            statement["predicateType"] == PREDICATE and
            subject["digest"] == {"sha256": image["manifest"][7:]} and
            definition["buildType"] == "https://github.com/moby/buildkit/blob/master/docs/attestations/slsa-definitions.md" and
            definition["internalParameters"]["targetPlatform"] == PLATFORM,
            "expected BuildKit provenance for the tested manifest")
    return blobs, provenance["digest"]


def verify_context(directory, target, manifests, tested, config_hash):
    service, command = target["id"].split("/")
    paths = {}
    for line in (directory / "context.sha256").read_text().splitlines():
        checksum, name = line.split("  ./", 1)
        require(re.fullmatch("[0-9a-f]{64}", checksum) and name not in paths and
                Path(name).as_posix() == name and ".." not in Path(name).parts and
                (name in ("go.mod", "go.sum") or name.startswith(("internal/", f"services/{service}/"))),
                f"{directory}: invalid build context path")
        paths[name] = checksum
    require(all(paths[key] == manifests[key] for key in ("go.mod", "go.sum")) and
            any(name.startswith(target["package"][2:] + "/") for name in paths),
            f"{directory}: missing or stale context inputs")
    paths[f"services/{service}/etc/{command}.yaml"] = config_hash
    for name, checksum in paths.items():
        source = subprocess.check_output(["git", "cat-file", "blob", f"{tested}:{name}"], cwd=ROOT)
        require(digest(source)[7:] == checksum, f"{name}: differs from tested commit")


def check_distribution(folder, files, security, binary):
    target = binary["target"]
    prefix = f"notices/{target}/"
    record = security["notices"][target]
    actual = {name: value for name, value in files.items() if name.startswith(prefix)}
    require(record["files"] == len(record["digests"]) > 0 and actual == record["digests"],
            f"{target}: missing or altered notices")
    covered = verify.unique([(d["Path"], d) for d in binary["dependencies"]
                             if d["Path"].startswith("github.com/riverqueue/")])
    roots = {}
    for path in actual:
        if path.startswith(prefix + "github.com/riverqueue/") and path.endswith("/go.mod"):
            module, = re.findall(r"^module\s+(\S+)", (folder / path).read_text(), re.MULTILINE)
            roots[path.removesuffix("go.mod")] = module
    require(len(roots) == len(covered) and set(roots.values()) == covered.keys(),
            f"{target}: missing or unexpected River source")
    for root, module in roots.items():
        dep = covered[module]
        require("Replace" not in dep and root + "LICENSE" in actual,
                f"{target}: expected original licensed source for {module}")
        nested = tuple(r for r in roots if r != root and r.startswith(root))
        lines = "".join(f"{actual[path][7:]}  {module}@{dep['Version']}/{path[len(root):]}\n"
                        for path in sorted(actual) if path.startswith(root) and not path.startswith(nested))
        checksum = base64.b64encode(hashlib.sha256(lines.encode()).digest()).decode()
        require(dep["Sum"] == "h1:" + checksum, f"{target}: source differs from {module}@{dep['Version']}")
    return set(actual)


def check_migrator(folder, security, files, full):
    tool = "_tools/dev/migrate"
    scan, = [entry for entry in security["go"] if entry["target"] == tool]
    require(scan["mode"] == "binary" and not scan["tests"] and
            scan["profile"] == dict(GOOS="linux", GOARCH="amd64", GOAMD64="v1", CGO_ENABLED="0")
            and re.fullmatch(DIGEST, scan["subject"]),
            "expected the scanned Linux migration binary")
    if full:
        require(digest((ROOT / "out/linux" / tool / "app").read_bytes()) == scan["subject"],
                "migration scan subject differs from the direct Linux build")
    return scan, check_distribution(folder, files, security, scan)


def read_checks(folder):
    checks = read(folder / "checks.json")
    cases = {(t["suite"], t["package"], t["name"]) for t in checks["tests"] if t["status"] == "pass"}
    return checks, cases


def check_histories(compatibility):
    require(compatibility["rollback_authorized"] is False, "source checks cannot authorize rollback")
    for family in ("jobs", "events"):
        history = compatibility[family]
        fixtures = history["fixtures"]
        require(history["status"] in ("new_baseline", "pass") and fixtures and
                all(re.fullmatch(DIGEST, fixture["sha256"]) for fixture in fixtures.values()),
                f"missing or failed {family} history")
        if family == "events":
            require(all(all(isinstance(row[k], str) and row[k] for k in ("subject", "type", "schema"))
                        for row in fixtures.values()), "missing event binding")


def verify_smoke(target, targets, smokes):
    key = target["id"]
    smoke = smokes[key]
    require(verify.valid_peers(target, targets), f"{key}: invalid peers or missing RPC provider")
    peers = smoke.get("peers")
    require(isinstance(peers, dict) and peers.keys() == set(target["peers"]),
            f"{key}: incomplete or unexpected peer receipts")
    for peer, receipt in peers.items():
        provider = smokes[peer]
        require(receipt == dict(id=peer, ref=provider["ref"], digest=provider["digest"],
                                config=provider["config"], config_sha256=provider["config_sha256"],
                                checks=["peer-outage", "peer-recovery"]),
                f"{key}: stale or incomplete peer receipt for {peer}")
    mode = target.get("mode")
    durable = mode == "durable"
    worker = target["kind"] == "worker"
    role = ("worker" if durable else "app") if target.get("postgres") else None
    require((mode in ("ticker", "durable") if worker else mode is None)
            and (not worker or durable == bool(target.get("postgres")))
            and (not target.get("jobs") or target.get("postgres"))
            and (durable or not (target.get("once") or target.get("jetstream")))
            and mode == smoke.get("mode") and role == target.get("role") == smoke.get("role"),
            f"{key}: invalid smoke mode or database role")
    checks = ["startup-refusals", "runtime-inspection"]
    if not durable:
        checks.append("healthy")
    for component, check in (("postgres", "postgres-migration"), ("cache", "valkey-acl"),
                             ("jetstream", "jetstream-mtls")):
        if any(targets[item].get(component) for item in [key, *target["peers"]]):
            checks.append(check)
    if durable:
        checks.extend(["durable-effect", "completed-pass" if target.get("once") else "stopped"])
    else:
        checks.extend(["ticks", "stopped"] if worker else ["drain"])
    if not target.get("once"):
        checks.append("term")
    require(smoke["checks"] == checks + ["cleanup"], f"{key}: incomplete smoke checks")


def check_migration(folder, files, target, image, binary, migrator, migrations, *, root=ROOT):
    key, tested = target["id"], image["revision"]
    owner = key.split("/")[0]
    package = f"images/{key}/migration/"
    schema = f"services/{owner}"
    require(stat.S_IMODE((folder / package / "migrate").stat().st_mode) == 0o555,
            f"{key}: migration command mode changed")
    manifest = read(folder / package / "manifest.json")
    profile = json.loads(subprocess.check_output(["go", "run", "./dev/migrate", "--plan", owner], cwd=ROOT))
    if migrations is not None:
        require(migrations["status"] == "pass" and profile == migrations["profiles"][schema] and
                manifest["files"] == migrations["owners"][schema],
                f"{key}: migration history differs from contract checks")
    require(manifest["binary"] == migrator["subject"] and target["role"] in profile["roles"] and
            files[package + "manifest.json"] == image["migration_manifest"] and
            manifest == dict(owner=owner, target=key, revision=tested, image=image["digest"],
                             binary=files[package + "migrate"], check=files[package + schema + "/verify.sql"],
                             files=manifest["files"], **profile),
            f"{key}: migration package differs from the admitted image or source")
    if "river" in profile:
        for executable in [migrator, binary] if target.get("jobs") else [migrator]:
            require(any(d["Path"] == "github.com/riverqueue/river" and
                        d["Version"] == profile["river"]["module"] for d in executable["dependencies"]),
                    f"{key}: executable differs from River profile")
    else:
        require(not target.get("jobs"), f"{key}: jobs require River migrations")
    paths = {package + name for name in ("migrate", "manifest.json", schema + "/verify.sql")}
    require(digest((root / schema / "verify.sql").read_bytes()) == manifest["check"],
            f"{key}: migration postconditions differ from source")
    directory = root / schema / "migrations"
    names = sorted(path.name for path in directory.glob("*.sql"))
    require(names and names == [entry["name"] for entry in manifest["files"]],
            f"{key}: missing or unexpected service SQL")
    for entry in manifest["files"]:
        path = schema + "/migrations/" + entry["name"]
        require(files[package + path] == entry["sha256"] == digest((root / path).read_bytes()),
                f"{key}: SQL hash mismatch")
        paths.add(package + path)
    return paths


def verify_inputs(folder, files, *, full):
    inputs = read(folder / "inputs.json")
    plan = read(folder / "plan.json")
    refs = read(folder / "refs.json")
    security = read(folder / "security.json")
    tested = inputs["tested"]
    revision, tree, epoch = subprocess.check_output(
        ["git", "show", "-s", "--format=%H%n%T%n%ct", "HEAD"], cwd=ROOT, text=True).split()
    require(inputs["schema"] == 1 and tested == revision and inputs["tree"] == tree and
            all(isinstance(inputs[key], str) and inputs[key] for key in ("repository", "run_id")) and
            type(inputs["attempt"]) is int and inputs["attempt"] > 0 and inputs["base"] != tested and
            (inputs["base"] is None or re.fullmatch("[0-9a-f]{40}", inputs["base"])), "invalid run identity")
    require(plan["schema"] == 1 and plan["tools"], "missing tool plan")
    require(security["status"] == "pass" and security["tested"] == tested, "missing or stale security results")
    targets = verify.unique([(t["id"], t) for t in plan["targets"]])
    require(targets and targets.keys() == refs.keys() and
            all(re.fullmatch(r"[a-z][a-z0-9]{0,30}/[a-z][a-z0-9]*(-[a-z0-9]+)*", k) for k in targets),
            "invalid or missing target")
    expected = {"inputs.json", "plan.json", "refs.json", "security.json"}
    migrations = None
    if full:
        tools = read(folder / "tools.json")
        module = tools["modules"][0]
        manifests = tools["manifests"]
        compiler = "go" + tools["tools"]["go"]["version"]
        compatibility = read(folder / "compatibility.json")
        require(compatibility["status"] == "pass" and
                all(compatibility[key] == inputs[key] for key in ("tested", "tree", "base")),
                "missing or stale compatibility results")
        check_histories(compatibility)
        migrations = compatibility["migrations"]
        verify_checks(*read_checks(folder), module, files, inputs)
        expected.update(("tools.json", "compatibility.json", "checks.json"))
    else:
        require(inputs["action"] == "images", "expected an image verification run")
        module = subprocess.check_output(["go", "list", "-m"], cwd=ROOT, text=True).strip()
        compiler = subprocess.check_output(["go", "env", "GOVERSION"], cwd=ROOT, text=True).strip()
        manifests = {name: digest((ROOT / name).read_bytes())[7:] for name in ("go.mod", "go.sum")}

    migrator = None
    database = any(t.get("postgres") for t in targets.values())
    require(not database or "dev/migrate" in plan["tools"], "PostgreSQL target missing its migration tool")
    if database or (full and "dev/migrate" in plan["tools"]):
        migrator, licenses = check_migrator(folder, security, files, full)
        expected.update(licenses)
    smokes = {k: read(folder / "images" / k / "smoke.json") for k in targets}
    for key, target in targets.items():
        owner, command = key.split("/")
        require(target["kind"] in ("api", "rpc", "worker") and
                target["package"] == f"./services/{owner}/cmd/{command}", f"{key}: invalid plan")
        prefix = f"images/{key}/"
        directory = folder / prefix
        image = read(directory / "image.json")
        smoke = smokes[key]
        scan = read(directory / "security.json")
        if target.get("postgres"):
            require(image["migration_manifest"] == smoke["migration_manifest"] and
                    re.fullmatch(DIGEST, image["migration_manifest"]),
                    f"{key}: migration smoke identity mismatch")
        else:
            require("migration_manifest" not in image and "migration_manifest" not in smoke,
                    f"{key}: unexpected migration identity")
        verify_smoke(target, targets, smokes)
        binary, = scan["go"]
        provenance = files[prefix + "provenance.json"]
        statement = read(directory / "provenance.json")
        artifact, = statement["subject"]
        require(image["id"] == smoke["id"] == key and image["revision"] == tested and
                image["platform"] == PLATFORM and type(image["source_date_epoch"]) is int and
                image["source_date_epoch"] == int(epoch) and
                all(re.fullmatch(DIGEST, value) for value in
                    (image["digest"], image["manifest"], image["config"], scan["inventory"], scan["spdx"],
                     "sha256:" + image["binary_sha256"], "sha256:" + smoke["config_sha256"])) and
                binary["subject"] == "sha256:" + image["binary_sha256"] and binary["target"] == key and
                binary["mode"] == "binary" and scan["tested"] == tested and
                statement["predicateType"] == PREDICATE and artifact["digest"] == {"sha256": image["manifest"][7:]} and
                re.fullmatch(r"127\.0\.0\.1:[0-9]{1,5}/[a-z0-9._-]+/" + key, image["repository"]) and
                image["repository"] + "@" + image["manifest"] == refs[key] == smoke["ref"] and
                image["manifest"] == scan["manifest"] and scan["status"] == "pass" and
                smoke["platform"] == PLATFORM and smoke["digest"] == image["digest"] and
                smoke["config"] == image["config"] and smoke["uid"] == smoke["gid"] == 65532 and
                type(smoke["exit"]) is int and smoke["exit"] == 0,
                f"{key}: stale or failed image checks")
        expected.update(prefix + name for name in ("image.json", "security.json", "smoke.json", "provenance.json"))
        payload = {prefix + name for name in ("context.sha256", "go-version.json", "inventory.syft.json",
                                              "sbom.spdx.json", "oci/index.json", "oci/oci-layout")}
        if target.get("postgres"):
            payload.update(check_migration(folder, files, target, image, binary, migrator, migrations))
        if full:
            with (ROOT / "out/linux" / key / "app").open("rb") as stream:
                require(hashlib.file_digest(stream, "sha256").hexdigest() == image["binary_sha256"],
                        f"{key}: image differs from the direct Linux build")
        verify_context(directory, target, manifests, tested, smoke["config_sha256"])
        version = read(directory / "go-version.json")
        settings = verify.unique([(s["Key"], s["Value"]) for s in version["Settings"]])
        require(version["Main"]["Path"] == module and
                version.get("Deps", []) == binary["dependencies"] and
                version["Path"] == f"{module}/{target['package'][2:]}" and
                version["GoVersion"] == compiler and
                settings["CGO_ENABLED"] == "0" and settings["GOOS"] == "linux" and
                settings["GOARCH"] == "amd64",
                f"{key}: wrong binary build information")
        blobs, attested = verify_graph(directory, image)
        for value in blobs:
            path = prefix + "oci/blobs/sha256/" + value
            require(files[path] == "sha256:" + value, f"{path}: corrupt blob")
            payload.add(path)
        syft = read(directory / "inventory.syft.json")
        catalog = syft["descriptor"]["configuration"]["packages"]
        require(catalog["golang"]["local-mod-cache-dir"] == "/nonexistent/go/pkg/mod"
                and catalog["java-archive"]["maven-localrepository-dir"] == "/nonexistent/.m2/repository",
                f"{key}: machine-specific inventory paths")
        packages = read(directory / "sbom.spdx.json")["packages"]
        require(attested == provenance and
                files[prefix + "inventory.syft.json"] == scan["inventory"] and
                files[prefix + "sbom.spdx.json"] == scan["spdx"] and
                syft["artifacts"] and len(syft["artifacts"]) == scan["packages"] and
                syft["source"]["metadata"]["manifestDigest"] == image["manifest"] and
                syft["source"]["metadata"]["userInput"] == refs[key] and
                any(p["name"] == image["repository"] and p["versionInfo"] == image["manifest"] for p in packages),
                f"{key}: wrong provenance or inventory")
        payload.update(check_distribution(folder, files, security, binary))
        expected.update(payload)
    differences = files.keys() ^ expected
    require(not differences, f"missing or unexpected files: {sorted(differences)[:5]!r}")


def verify_checks(checks, cases, module, files, inputs, *, root=ROOT):
    identity = ("tested", "tree", "base", "run_id", "attempt")
    phases = ["plain", "source", "contracts", "data", "messaging", "security", "images"]
    suites = {"ordinary", "race", "probe", "contract", "data", "messaging"}
    ordinary = verify.required_tests(module)
    _, probes = verify.probe_suite(module)
    for suite, expected in (("ordinary", ordinary), ("race", ordinary), ("probe", probes),
                            ("contract", verify.contract_tests(module))):
        require(all((suite, package, name) in cases for package, name in expected),
                f"incomplete named {suite} checks")
    for suite in ("data", "messaging"):
        required = checks["suites"][suite]["required"]
        incomplete = f"incomplete named {suite} checks"
        require(required and len(set(required)) == len(required), incomplete)
        for entry in required:
            if suite == "data":
                package, name = "tests/integration", entry
            else:
                package, _, name = entry.partition(" ")
            require((suite, module + "/" + package, name) in cases, incomplete)
        require(required == (root / f"dev/policy/{suite}-tests.txt").read_text().splitlines(),
                f"{suite} test policy differs from tested checkout")
    require(type(checks["attempt"]) is int and checks["status"] == "pass" and
            checks["phases"] == phases and
            checks["plan"] == files["plan.json"][7:] and
            all(checks[k] == inputs[k] for k in identity) and
            len(cases) == len(checks["tests"]) and {s for s, _, _ in cases} == suites == checks["suites"].keys() and
            all(isinstance(p, str) and p in checks["suites"][s]["packages"] and
                isinstance(n, str) and n for s, p, n in cases),
            "incomplete, failed or mismatched checks")


if __name__ == "__main__":
    try:
        require(len(sys.argv) == 3 and sys.argv[1] in ("check", "images"), "expected check DIR or images DIR")
        folder = Path(sys.argv[2]).absolute()
        verify_inputs(folder, inventory(folder), full=sys.argv[1] == "check")
    except (OSError, ValueError, TypeError, KeyError, AttributeError, IndexError, EOFError,
            RecursionError, tarfile.TarError, subprocess.SubprocessError) as error:
        sys.exit(f"release: {error}")
