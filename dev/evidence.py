"""Validate full runs and sealed candidates. Only the transfer rehearsal uses a registry."""

import base64
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import signal
import stat
import subprocess
import sys
import tarfile
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = json.loads((ROOT / "build/evidence.schema.json").read_text())
INDEX = "application/vnd.oci.image.index.v1+json"
MANIFEST = "application/vnd.oci.image.manifest.v1+json"
PREDICATE = "https://slsa.dev/provenance/v1"
PLATFORM = "linux/amd64"
MIB = 1024 * 1024
PROBE_MARKER = b"smoke-sensitive-probe"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def unique(pairs):
    result = dict(pairs)
    require(len(pairs) == len(result), "duplicate JSON key")
    return result


def read(path):
    require(path.stat().st_size <= 64 * MIB, f"{path}: metadata too large")
    obj = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique)
    require(isinstance(obj, dict), f"{path}: expected object")
    return obj


def encoded(obj):
    return (json.dumps(obj, sort_keys=True, indent=2, allow_nan=False) + "\n").encode()


def create(path, content):
    with path.open("xb") as out:
        out.write(content)


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def inventory(root, *, sealed=False):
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
                before = len(files)
                visit(path)
                require(not sealed or len(files) > before, f"unexpected empty directory {name}")
                continue
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, f"unsafe file {name}")
            total += info.st_size
            require(total <= 4 * 1024 * MIB and len(files) < 100000 and
                    (info.st_size <= 64 * MIB or "/oci/blobs/sha256/" in name), "candidate too large")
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
                re.fullmatch(SCHEMA["$defs"]["digest"]["pattern"], value), "invalid OCI descriptor")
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
            root["annotations"]["org.opencontainers.image.ref.name"] == "candidate" and
            root["digest"] == image["digest"], "wrong candidate index")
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
    if tested:
        paths[f"services/{service}/etc/{command}.yaml"] = config_hash
        for name, checksum in paths.items():
            source = subprocess.check_output(["git", "cat-file", "blob", f"{tested}:{name}"], cwd=ROOT)
            require(digest(source)[7:] == checksum, f"{name}: differs from tested commit")


def check_distribution(folder, files, security, binary, include=True, *, legacy=False):
    target = binary["target"]
    prefix = f"notices/{target}/"
    record = security["notices"][target]
    actual = {name: value for name, value in files.items() if name.startswith(prefix)}
    if legacy and target != "_tools/dev/migrate":
        require("digests" not in record and "dependencies" not in binary and
                len(actual) == record["files"] > 0, f"{target}: missing or mixed legacy notices")
        return set(actual)
    require(record["files"] == len(record["digests"]) > 0 and
            actual == (record["digests"] if include else {}),
            f"{target}: missing or altered notices")
    if not include or legacy:
        return set(actual)

    covered = unique([(d["Path"], d) for d in binary["dependencies"]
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


def check_migrator(folder, security, files, local, include, *, legacy):
    tool = "_tools/dev/migrate"
    scan, = [entry for entry in security["go"] if entry["target"] == tool]
    require(scan["mode"] == "binary" and not scan["tests"] and
            scan["profile"] == dict(GOOS="linux", GOARCH="amd64", GOAMD64="v1", CGO_ENABLED="0")
            and re.fullmatch(SCHEMA["$defs"]["digest"]["pattern"], scan["subject"]),
            "expected the scanned Linux migration binary")
    if local:
        require(digest((ROOT / "out/linux" / tool / "app").read_bytes()) == scan["subject"],
                "migration scan subject differs from the direct Linux build")
    return scan, check_distribution(folder, files, security, scan, include, legacy=legacy)


def read_checks(folder):
    checks = read(folder / "checks.json")
    cases = {(t["suite"], t["package"], t["name"]) for t in checks["tests"] if t["status"] == "pass"}
    return checks, cases


def check_histories(compatibility, targets, cases, module):
    require(compatibility["rollback_authorized"] is False, "first release cannot authorize rollback")
    for family, feature, reader in (("jobs", "jobs", "TestRetainedTask"),
                                    ("events", "jetstream", "TestRetainedEvent")):
        history = compatibility[family]
        fixtures = history.get("fixtures", {})
        require(history["status"] in ("new_baseline", "pass", "not_applicable"),
                f"failed {family} history")
        owners = {key.split("/")[0] for key, target in targets.items() if target.get(feature)}
        if compatibility["mode"] == "template":
            require(fixtures, f"missing template {family} fixtures")
        if fixtures or owners:
            require(history["status"] != "not_applicable" and fixtures and
                    all(re.fullmatch(SCHEMA["$defs"]["digest"]["pattern"], fixture["sha256"])
                        for fixture in fixtures.values()), f"missing or failed {family} history")
            if family == "events":
                require(all(all(isinstance(row[k], str) and row[k] for k in ("subject", "type", "schema"))
                            for row in fixtures.values()), "missing event binding")
        if compatibility["mode"] == "product":
            owners.update(name.split("_")[0] for name in fixtures)
            for owner in owners:
                require(any(name.startswith(owner + "_") for name in fixtures) and
                        any(suite == "ordinary" and name == reader and package.startswith(f"{module}/services/{owner}/")
                            for suite, package, name in cases),
                        f"{owner}: missing retained {family} fixture or reader result")


def verify_smoke(target, targets, smoke):
    key = target["id"]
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
    if target["peers"]:
        checks.extend(["peer-outage", "peer-recovery"])
    if durable:
        checks.extend(["durable-effect", "completed-pass" if target.get("once") else "stopped"])
    else:
        checks.extend(["ticks", "stopped"] if worker else ["drain"])
    if not target.get("once"):
        checks.append("term")
    require(smoke["checks"] == checks + ["cleanup"], f"{key}: incomplete smoke checks")


def evidence_stage(action, inputs, plan, compatibility, files):
    if action != "verify" or "recovery" in compatibility or "recovery.md" in files:
        return "messaging"
    require(not any({"mode", "role", "jobs", "jetstream", "once"} & t.keys() for t in plan["targets"])
            and "profiles" not in compatibility["migrations"]
            and all("fixtures" not in compatibility[k] for k in ("jobs", "events")),
            "missing recovery procedure for Messaging evidence")
    if inputs["mode"] == "template" and "dev/migrate" not in plan["tools"]:
        require(plan["tools"] == ["dev/generator", "dev/repo"] and
                compatibility["migrations"]["status"] == "not_applicable" and
                not any(t.get("postgres") or t.get("cache") for t in plan["targets"]),
                "inconsistent pre-Data template archive")
        return "pre-data"
    return "data"


def verify_inputs(folder, files, inputs, action, request):
    local = action == "check"
    plan = read(folder / "plan.json")
    tools = read(folder / "tools.json")
    refs = read(folder / "refs.json")
    security = read(folder / "security.json")
    compatibility = read(folder / "compatibility.json")
    tested = inputs["tested"]
    source = {k: inputs[k] for k in ("tested", "tree", "repository", "attempt", "run_id")}
    revision = SCHEMA["$defs"]["revision"]["pattern"]
    require(type(inputs["schema"]) is int and inputs["schema"] == 1 and inputs["mode"] in ("product", "template") and
            all(isinstance(source[key], str) and source[key] for key in ("repository", "run_id")) and
            type(inputs["attempt"]) is int and inputs["attempt"] > 0 and
            re.fullmatch(revision, tested) and re.fullmatch(revision, inputs["tree"]) and
            inputs["base"] != tested and
            (inputs["base"] is None or re.fullmatch(revision, inputs["base"])), "invalid run identity")
    require(type(plan["schema"]) is int and plan["schema"] == 1 and plan["tools"] and tools["tools"] and tools["modules"],
            "missing tool or module plan")
    require(security["status"] == "pass" and security["tested"] == tested and
            compatibility["status"] == "pass" and compatibility["release"] == "first-release" and
            all(compatibility[key] == inputs[key] for key in ("tested", "tree", "base", "mode")),
            "missing or stale security/compatibility results")
    expected = {"inputs.json", "plan.json", "tools.json", "refs.json", "security.json",
                "compatibility.json", "checks.json"}
    if inputs["mode"] == "template":
        product = read(folder / "product.json")
        require(product["status"] == "pass" and product["source_commit"] == tested,
                "failed or stale product test")
        expected.add("product.json")
    if local:
        tree, epoch = subprocess.check_output(
            ["git", "show", "-s", "--format=%T%n%ct", tested], cwd=ROOT, text=True).split()
        require(tree == inputs["tree"], "tree differs from tested commit")

    targets = {t["id"]: t for t in plan["targets"]}
    require(targets and targets.keys() == refs.keys() and len(targets) == len(plan["targets"]) and
            all(re.fullmatch(SCHEMA["$defs"]["id"]["pattern"], k) for k in targets),
            "invalid, missing or duplicate target")
    subject = inputs["subject"] if inputs["action"] == "candidate" else None
    stage = evidence_stage(action, inputs, plan, compatibility, files)
    legacy = stage != "messaging"
    if not local or inputs["action"] == "candidate":
        require(subject in targets and inputs["base"], "expected a candidate request for a planned target")
        validate_version(inputs["version"])
        if not legacy:
            require(compatibility["recovery"] == files["recovery.md"], "missing or altered recovery procedure")
            expected.add("recovery.md")
    module = tools["modules"][0]
    if not legacy:
        checks, cases = read_checks(folder)
        check_histories(compatibility, targets, cases, module)
    projected = expected.copy()
    migrator = None
    require("dev/migrate" in plan["tools"] or not any(t.get("postgres") for t in targets.values()),
            "PostgreSQL target missing its migration tool")
    if "dev/migrate" in plan["tools"]:
        ship = bool(subject and targets[subject].get("postgres"))
        migrator, licenses = check_migrator(folder, security, files, local, action != "verify" or ship,
                                           legacy=legacy)
        expected.update(licenses)
        if ship:
            projected.update(licenses)
    records = {k: read(folder / "images" / k / "image.json") for k in targets}
    images = {}
    for key, target in targets.items():
        owner, command = key.split("/")
        peers = target["peers"]
        require(target["kind"] in ("api", "rpc", "worker") and
                target["package"] == f"./services/{owner}/cmd/{command}" and
                isinstance(peers, list) and (not peers or (target["kind"] == "api" and
                len(peers) == 1 and targets[peers[0]]["kind"] == "rpc")), f"{key}: invalid plan")
        prefix = f"images/{key}/"
        directory = folder / prefix
        image = records[key]
        smoke = read(directory / "smoke.json")
        scan = read(directory / "security.json")
        if target.get("postgres"):
            require(image["migration_manifest"] == smoke["migration_manifest"] and
                    re.fullmatch(SCHEMA["$defs"]["digest"]["pattern"], image["migration_manifest"]),
                    f"{key}: migration smoke identity mismatch")
        else:
            require("migration_manifest" not in image and "migration_manifest" not in smoke,
                    f"{key}: unexpected migration identity")
        if legacy:
            require("mode" not in smoke and "role" not in smoke, f"{key}: mixed legacy smoke evidence")
            defaults = dict(mode="ticker" if target["kind"] == "worker" else None,
                            role="app" if target.get("postgres") else None)
            verify_smoke(target | defaults, targets, smoke | defaults)
        else:
            verify_smoke(target, targets, smoke)
        binary, = scan["go"]
        provenance = files[prefix + "provenance.json"]
        statement = read(directory / "provenance.json")
        artifact, = statement["subject"]
        require(image["id"] == smoke["id"] == key and image["revision"] == tested and
                image["platform"] == PLATFORM and type(image["source_date_epoch"]) is int and
                (not local or image["source_date_epoch"] == int(epoch)) and
                all(re.fullmatch(SCHEMA["$defs"]["digest"]["pattern"], value) for value in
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
                type(smoke["exit"]) is int and smoke["exit"] == 0 and
                smoke["peers"] == [{"id": p, "ref": refs[p], "digest": records[p]["digest"],
                                    "config": records[p]["config"]} for p in peers],
                f"{key}: stale or failed image checks")
        images[key] = {
            "digest": image["digest"], "manifest": image["manifest"], "config": image["config"],
            "platform": PLATFORM, "binary_sha256": "sha256:" + image["binary_sha256"],
            "inventory": scan["inventory"], "spdx": scan["spdx"], "provenance": provenance,
            "peers": {p: records[p]["digest"] for p in peers},
        }
        receipts = {prefix + name for name in ("image.json", "security.json", "smoke.json", "provenance.json")}
        expected.update(receipts)
        projected.update(receipts)
        selected = subject is None or key == subject
        if action == "verify" and not selected:
            continue

        payload = {prefix + name for name in ("context.sha256", "go-version.json", "inventory.syft.json",
                                              "sbom.spdx.json", "oci/index.json", "oci/oci-layout")}
        if target.get("postgres"):
            package = prefix + "migration/"
            schema = "services/" + owner
            require(stat.S_IMODE((folder / package / "migrate").stat().st_mode) == 0o555,
                    f"{key}: migration command mode changed")
            manifest = read(folder / package / "manifest.json")
            migrations = compatibility["migrations"]
            profile = {} if legacy else migrations["profiles"][schema]
            require(migrations["status"] == "pass" and manifest["binary"] == migrator["subject"] and
                    (legacy or target["role"] in profile["roles"]) and
                    files[package + "manifest.json"] == image["migration_manifest"] and
                    manifest == dict(owner=owner, target=key, revision=tested, image=image["digest"],
                                     binary=files[package + "migrate"], check=files[package + schema + "/verify.sql"],
                                     files=migrations["owners"][schema], **profile),
                    f"{key}: migration package differs from the admitted image or source")
            if "river" in profile:
                for executable in [migrator, binary] if target.get("jobs") else [migrator]:
                    require(any(d["Path"] == "github.com/riverqueue/river" and
                                d["Version"] == profile["river"]["module"] for d in executable["dependencies"]),
                            f"{key}: executable differs from River profile")
            else:
                require(not target.get("jobs"), f"{key}: jobs require River migrations")
            payload.update(package + name for name in ("migrate", "manifest.json", schema + "/verify.sql"))
            require(manifest["files"], "Missing service SQL")
            for entry in manifest["files"]:
                path = package + schema + "/migrations/" + entry["name"]
                require(files[path] == entry["sha256"], f"{key}: SQL hash mismatch")
                payload.add(path)
            if local:
                approved = subprocess.check_output(["go", "run", "./dev/migrate", "--plan", owner], cwd=ROOT)
                require(json.loads(approved) == profile and
                        digest((ROOT / schema / "verify.sql").read_bytes()) == manifest["check"],
                        f"{key}: migration profile or postconditions differ from source build")
        if local:
            with (ROOT / "out/linux" / key / "app").open("rb") as stream:
                require(hashlib.file_digest(stream, "sha256").hexdigest() == image["binary_sha256"],
                        f"{key}: image differs from the direct Linux build")
        verify_context(directory, target, tools["manifests"], tested if local else None,
                       smoke["config_sha256"])
        version = read(directory / "go-version.json")
        settings = unique([(s["Key"], s["Value"]) for s in version["Settings"]])
        require(version["Main"]["Path"] == module and
                (legacy or version.get("Deps", []) == binary["dependencies"]) and
                version["Path"] == f"{module}/{target['package'][2:]}" and
                version["GoVersion"] == "go" + tools["tools"]["go"]["version"] and
                settings["CGO_ENABLED"] == "0" and settings["GOOS"] == "linux" and
                settings["GOARCH"] == "amd64",
                f"{key}: wrong binary build information")
        blobs, attested = verify_graph(directory, image)
        for value in blobs:
            path = prefix + "oci/blobs/sha256/" + value
            require(files[path] == "sha256:" + value, f"{path}: corrupt blob")
            payload.add(path)
        syft = read(directory / "inventory.syft.json")
        if stage != "pre-data":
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
        payload.update(check_distribution(folder, files, security, binary, legacy=legacy))
        expected.update(payload)
        if selected:
            projected.update(payload)
    if action == "seal":
        require(request == (subject, inputs["version"]), "unexpected candidate request")
    if legacy:
        checks, cases = read_checks(folder)
    verify_checks(checks, cases, module, files, inputs, sealed=action == "verify", stage=stage)
    source["images"] = images
    return source, expected, projected


def verify_checks(checks, cases, module, files, inputs, *, sealed, stage):
    identity = ["tested", "run_id", "attempt"]
    if stage == "messaging":
        identity.extend(("tree", "base"))
    else:
        require(sealed and "tree" not in checks and "base" not in checks, "mixed legacy checks")
    phases = ["plain", "source", "contracts"]
    suites = {"ordinary", "race"}
    if inputs["mode"] == "template":
        required_suites = {"pre-data": (), "data": ("data",), "messaging": ("data", "messaging")}[stage]
        phases.extend((*required_suites, "product"))
        suites.update(("contract", "adoption", *required_suites))
        for suite in required_suites:
            required = checks["suites"][suite]["required"]
            incomplete = f"incomplete named {suite} checks"
            require(required and len(set(required)) == len(required), incomplete)
            for entry in required:
                if suite == "data":
                    package, name = "tests/integration", entry
                else:
                    package, _, name = entry.partition(" ")
                require((suite, module + "/" + package, name) in cases, incomplete)
            if not sealed:
                require(required == (ROOT / f"dev/policy/{suite}-tests.txt").read_text().splitlines(),
                        f"{suite} test policy differs from tested checkout")
    require(type(checks["attempt"]) is int and checks["status"] == "pass" and
            checks["phases"] == phases + ["security", "images"] and
            checks["plan"] == files["plan.json"][7:] and
            all(checks[k] == inputs[k] for k in identity) and
            len(cases) == len(checks["tests"]) and {s for s, _, _ in cases} == suites == checks["suites"].keys() and
            all(isinstance(p, str) and p in checks["suites"][s]["packages"] and
                isinstance(n, str) and n for s, p, n in cases),
            "incomplete, failed or mismatched checks")


@contextmanager
def local_registry(scratch, name):
    ref = read(ROOT / "build/images.lock.json")["registry"]
    require(re.fullmatch(r"registry:3[.0-9]+@sha256:[0-9a-f]{64}", ref), "unpinned registry")
    host = subprocess.check_output(["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"],
                                   text=True, timeout=30).strip()
    require(host.startswith("unix://"), "rehearsal requires a local Docker socket")
    docker = ["docker", "--host", host]
    bridge = run(scratch, *docker, "network", "create", f"rehearse-{scratch.name}-{name}").decode().strip()
    cid = scratch / name
    try:
        run(scratch, *docker, "run", "--rm", "-d", "--pull=never", "--cidfile", cid,
            "--network", bridge, "-e", "OTEL_TRACES_EXPORTER=none", "-p", "127.0.0.1::5000", ref)
        endpoint = run(scratch, *docker, "port", cid.read_text().strip(), "5000/tcp").decode().strip()
        require(re.fullmatch(r"127\.0\.0\.1:[0-9]{1,5}", endpoint), "expected loopback registry")
        run(scratch, "curl", "-qfsS", "--noproxy", "*", "--retry", "8", "--retry-all-errors",
            "--retry-delay", "1", "--max-time", "3", f"http://{endpoint}/v2/")
        yield endpoint
    finally:
        try:
            if cid.exists() and cid.read_text().strip():
                run(scratch, *docker, "rm", "-fv", cid.read_text().strip())
        finally:
            run(scratch, *docker, "network", "rm", bridge)


def run(scratch, *args, reject=None):
    env = {"PATH": os.environ["PATH"], "HOME": str(scratch), "DOCKER_CONFIG": str(scratch),
           "HTTP_PROXY": "http://127.0.0.1:1", "HTTPS_PROXY": "http://127.0.0.1:1",
           "NO_PROXY": "127.0.0.1", "COSIGN_PASSWORD": ""}
    result = subprocess.run(args, check=False, cwd=scratch, env=env, stdin=subprocess.DEVNULL,
                            capture_output=True, timeout=180)
    if reject:
        require(result.returncode == 1 and reject in result.stderr, f"failed negative control: {reject!r}")
    elif result.returncode:
        raise ValueError(f"{args[0]} failed: {result.stderr.decode(errors='replace')}")
    return result.stdout


def record_version(path, value):
    try:
        create(path, value.encode())
        return "created"
    except FileExistsError:
        return "replay" if path.read_text() == value else "conflict"


def transfer(scratch, directory, source, destination, key, image, version):
    root, manifest = image["digest"], image["manifest"]
    src = f"docker://{source}/{key}"
    dst = f"{destination}/{key}"
    skopeo = ["skopeo", "--policy", "policy.json"]
    copy = [*skopeo, "copy", "--quiet", "--all", "--preserve-digests"]
    push = ["--dest-no-creds", "--dest-tls-verify=false"]
    pull = ["--src-no-creds", "--src-tls-verify=false"]
    run(scratch, *copy, *push, f"oci:{directory}/oci:candidate", src + ":candidate")
    run(scratch, *copy, *pull, *push, src + "@" + root, f"docker://{dst}:stage")
    restored = scratch / "restore" / key
    restored.parent.mkdir(exist_ok=True, parents=True)
    run(scratch, *copy, *pull, f"docker://{dst}@{root}", f"oci:{restored}:candidate")
    expected = inventory(directory / "oci/blobs")
    require(inventory(restored / "blobs") == expected and
            read(restored / "index.json")["manifests"][0]["digest"] == root,
            f"{key}: changed graph on restore")
    ref = dst + "@" + root
    bundle = directory / "index.bundle"
    run(scratch, "cosign", "sign", "-y", "--allow-http-registry", "--key", "cosign.key",
        "--signing-config", "signing.json", "--bundle", bundle, ref)
    verify = ["cosign", "verify", "--allow-http-registry", "--insecure-ignore-tlog",
              "--trusted-root", "root.json", "--key"]
    run(scratch, *verify, "cosign.pub", ref)
    run(scratch, *verify, "wrong.pub", ref, reject=b"failed to verify signature")
    verify_bundle(scratch, directory, manifest, "cosign.pub", reject=b"digests do not match")

    journal = restored.parent / (restored.name + "." + version)
    require(record_version(journal, root) == "created" and record_version(journal, root) == "replay" and
            record_version(journal, manifest) == "conflict", "version replay or conflict not detected")
    actual = run(scratch, *skopeo, "inspect", "--raw", "--no-creds", "--tls-verify=false",
                 "docker://" + dst + ":stage")
    require(digest(actual) == journal.read_text(), "staged digest changed")
    run(scratch, *verify, "cosign.pub", ref)


def verify_bundle(scratch, directory, value, public, reject=None):
    run(scratch, "cosign", "verify-blob-attestation", "--key", public, "--trusted-root", "root.json",
        "--insecure-ignore-tlog", "--type", "https://sigstore.dev/cosign/sign/v1",
        "--bundle", directory / "index.bundle", directory / "oci/blobs/sha256" / value[7:], reject=reject)


def verify_receipt(scratch, folder, receipt, reject=None):
    run(scratch, "cosign", "verify-blob", "--key", folder / "rehearsal.pub", "--trusted-root", "root.json",
        "--insecure-ignore-tlog", "--bundle", folder / "rehearsal.bundle", receipt, reject=reject)


def rehearse(scratch, folder, source, receipt, version):
    require(":" not in str(folder), "OCI paths cannot contain colons")
    run(scratch, "cosign", "signing-config", "create", "--out", "signing.json")
    run(scratch, "cosign", "generate-key-pair")
    run(scratch, "cosign", "generate-key-pair", "--output-key-prefix", "wrong")
    create(folder / "rehearsal.pub", (scratch / "cosign.pub").read_bytes())
    with local_registry(scratch, "src") as src, local_registry(scratch, "dst") as dst:
        allow = [{"type": "insecureAcceptAnything"}]
        policy = {"default": [{"type": "reject"}],
                  "transports": {"oci": {"": allow}, "docker": {src: allow, dst: allow}}}
        create(scratch / "policy.json", encoded(policy))
        for key, image in source["images"].items():
            print(f"Restoring {key}@{image['digest']} with a test-only key", flush=True)
            transfer(scratch, folder / "images" / key, src, dst, key, image, version)
    create(folder / "rehearsal.json", receipt)
    run(scratch, "cosign", "sign-blob", "-y", "--key", "cosign.key", "--signing-config", "signing.json",
        "--bundle", folder / "rehearsal.bundle", folder / "rehearsal.json")
    altered = json.loads(receipt)
    altered["tested"] = "0" * 40
    create(scratch / "wrong.json", encoded(altered))
    verify_receipt(scratch, folder, "wrong.json", reject=b"failed to verify signature")


def check_files(files, expected):
    differences = files.keys() ^ expected
    require(not differences, f"missing or unexpected files: {sorted(differences)[:5]!r}")


def validate_version(version):
    rule = SCHEMA["properties"]["version"]
    require(len(version) <= rule["maxLength"] and re.fullmatch(rule["pattern"], version),
            "expected vMAJOR.MINOR.PATCH")


def copy_candidate(folder, attachments, release, sums):
    destination = folder.parent / "candidate"
    destination.mkdir(mode=0o700)
    for name in sorted(attachments):
        target = destination / name
        target.parent.mkdir(parents=True, exist_ok=True)
        with (folder / name).open("rb") as src, target.open("xb") as dst:
            shutil.copyfileobj(src, dst)
        if name.endswith("/migration/migrate"):
            target.chmod(0o555)
    require(inventory(destination) == attachments, "evidence changed while sealing")
    create(destination / "release.json", release)
    create(destination / "SHA256SUMS", sums)


def main(action, directory, *request):
    if action == "request":
        require(len(request) == 1 and re.fullmatch(SCHEMA["$defs"]["id"]["pattern"], directory),
                "expected a full service/command ID")
        validate_version(request[0])
        return
    require((action in ("check", "verify") and not request) or (action == "seal" and len(request) == 2),
            "expected check DIR, verify DIR or seal DIR SERVICE/COMMAND vX.Y.Z")
    folder = Path(directory).absolute()
    files = inventory(folder, sealed=action == "verify")
    inputs = read(folder / "inputs.json")
    source, expected, projected = verify_inputs(folder, files, inputs, action, request)
    subject, version = inputs["subject"], inputs["version"]
    if action == "check":
        check_files(files, expected)
        if inputs["mode"] == "product" and inputs["action"] != "candidate":
            return
    if action == "verify":
        full = read(folder / "rehearsal.json")["evidence"]
        require(re.fullmatch(SCHEMA["$defs"]["digest"]["pattern"], full), "missing full evidence digest")
    else:
        full = digest(encoded({k: files[k] for k in expected}))
    receipt = encoded(dict(**source, trust="test-only", status="pass", subject=subject, version=version,
                           controls=["round-trip", "wrong-key", "wrong-manifest", "version-conflict"],
                           evidence=full, attachments=digest(encoded({k: files[k] for k in projected}))))
    with TemporaryDirectory() as work:
        scratch = Path(work)
        run(scratch, "cosign", "trusted-root", "create", "--out", "root.json")
        if action == "check":
            rehearse(scratch, folder, source, receipt, version if inputs["action"] == "candidate" else "v0.0.0")
        require((folder / "rehearsal.json").read_bytes() == receipt, "run differs from signed transfer")
        verify_receipt(scratch, folder, folder / "rehearsal.json")
        signed = {"rehearsal.json", "rehearsal.pub", "rehearsal.bundle"}
        expected.update(signed)
        projected.update(signed)
        for key, image in source["images"].items():
            if action == "verify" and key != subject:
                continue
            verify_bundle(scratch, folder / "images" / key, image["digest"], folder / "rehearsal.pub")
            expected.add(f"images/{key}/index.bundle")
            if key == subject:
                projected.add(f"images/{key}/index.bundle")
    if action == "check":
        return

    sealed = {"release.json", "SHA256SUMS"}
    check_files(files, expected | sealed if action == "verify" else expected)
    attachments = {k: files[k] for k in projected}
    source["images"] = {subject: source["images"][subject]}
    release = encoded(dict(**source, schema=1, trust="test-only", previous="first-release",
                           subject=subject, version=version, files=attachments))
    files["release.json"] = digest(release)
    sums = "".join(f"{files[name][7:]}  {name}\n" for name in sorted(projected | {"release.json"})).encode()
    if action == "seal":
        copy_candidate(folder, attachments, release, sums)
    else:
        require((folder / "release.json").read_bytes() == release, "invalid release manifest")
        require((folder / "SHA256SUMS").read_bytes() == sums, "invalid checksum set")
    print(f"{action}: {subject} {version} {source['images'][subject]['digest']} (test-only)")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        main(*sys.argv[1:])
    except (OSError, ValueError, TypeError, KeyError, AttributeError, IndexError, EOFError,
            RecursionError, tarfile.TarError, subprocess.SubprocessError) as error:
        sys.exit(f"release: {error}")
