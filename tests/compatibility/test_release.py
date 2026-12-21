"""Exercise image, migration and corresponding source checks without a registry."""
import json
from pathlib import Path
import runpy
import subprocess
import tempfile
import unittest


gate = runpy.run_path("dev/evidence.py")


class Distribution(unittest.TestCase):
    def test_nested_modules_and_altered_source(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        target = "_tools/dev/migrate"
        notices = root / "notices" / target
        river = "github.com/riverqueue/river"
        deps = []
        for module in (river, river + "/riverdriver", river + "/riverdriver/riverpgxv5"):
            metadata = json.loads(subprocess.check_output(["go", "mod", "download", "-json", module]))
            deps.append({k: metadata[k] for k in ("Path", "Version", "Sum")})
            folder = Path(metadata["Dir"])
            for path in folder.rglob("*"):
                if path.is_file():
                    dest = notices / module / path.relative_to(folder)
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_bytes(path.read_bytes())

        def verify():
            files = gate["inventory"](root)
            report = dict(notices={target: dict(files=len(files), digests=files)})
            result = gate["check_distribution"](root, files, report, dict(target=target, dependencies=deps))
            self.assertEqual(result, files.keys())

        verify()
        driver = notices / river / "riverdriver/riverpgxv5"
        source = next(driver.glob("*.go"))
        raw = source.read_bytes()
        source.write_bytes(raw + b"\n")
        with self.assertRaisesRegex(ValueError, "source differs"):
            verify()
        source.unlink()
        with self.assertRaisesRegex(ValueError, "source differs"):
            verify()
        source.write_bytes(raw)
        verify()
        (driver / "LICENSE").unlink()
        with self.assertRaisesRegex(ValueError, "licensed source"):
            verify()


class Handoff(unittest.TestCase):
    def test_selected_smoke_needs_only_its_dependencies(self):
        solo = dict(id="solo/solo", kind="api", peers=[])
        notes = dict(id="notes/notes", kind="api", peers=[], postgres=True, role="app")
        targets = {row["id"]: row for row in (solo, notes)}
        startup = ["startup-refusals", "runtime-inspection", "healthy"]
        stop = ["drain", "term", "cleanup"]
        smoke = dict(checks=startup + stop, peers={})

        def verify(target, receipt):
            gate["verify_smoke"](target, targets, {target["id"]: receipt})

        verify(solo, smoke)
        with self.assertRaisesRegex(ValueError, "role"):
            verify(solo, smoke | dict(role="app"))
        with self.assertRaisesRegex(ValueError, "incomplete smoke"):
            verify(notes, smoke | dict(role="app"))
        data = dict(role="app", checks=startup + ["postgres-migration"] + stop, peers={})
        verify(notes, data)
        with self.assertRaisesRegex(ValueError, "role"):
            verify(notes, data | dict(role="worker"))

    def test_api_receipt_binds_each_outage_and_recovery_to_the_provider(self):
        catalog, rates = "catalog/catalog", "rates/rates"
        api = dict(id="quotes/quotes", kind="api", peers=[catalog, rates])
        targets = {api["id"]: api, catalog: dict(kind="rpc", postgres=True), rates: dict(kind="rpc")}
        checks = ["startup-refusals", "runtime-inspection", "healthy", "postgres-migration",
                  "drain", "term", "cleanup"]
        providers = {}
        for peer in (catalog, rates):
            manifest, index, config, yaml = (
                gate["digest"](f"{peer}/{field}".encode()) for field in ("manifest", "index", "config", "yaml")
            )
            providers[peer] = dict(id=peer, ref=f"registry/{peer}@{manifest}", digest=index,
                                   config=config, config_sha256=yaml[7:])
        peers = {key: record | dict(checks=["peer-outage", "peer-recovery"])
                 for key, record in providers.items()}

        def verify(receipts, plan=api, observed=checks):
            smoke = dict(peers=receipts, checks=observed)
            gate["verify_smoke"](plan, targets, providers | {api["id"]: smoke})

        verify(peers)
        verify({catalog: peers[catalog]}, api | dict(peers=[catalog]))
        with self.assertRaisesRegex(ValueError, "incomplete smoke"):
            verify(peers, observed=[check for check in checks if check != "postgres-migration"])
        for invalid in ([catalog, catalog], [rates, catalog], [catalog, "missing/missing"]):
            with self.subTest(plan=invalid), self.assertRaisesRegex(ValueError, "invalid peers"):
                verify(peers, api | dict(peers=invalid))
        for invalid in (list(peers.values()), {rates: peers[rates]}, {catalog: peers[catalog], rates: peers[catalog]},
                        {catalog: peers[rates], rates: peers[catalog]}, peers | {"extra/extra": peers[rates]}):
            with self.subTest(receipts=invalid), self.assertRaisesRegex(ValueError, "peer"):
                verify(invalid)
        for peer, other in ((rates, catalog), (catalog, rates)):
            for field in ("id", "ref", "digest", "config", "config_sha256"):
                with self.subTest(peer=peer, field=field), self.assertRaisesRegex(ValueError, "peer"):
                    verify(peers | {peer: peers[peer] | {field: peers[other][field]}})
            for remaining in (["peer-outage"], ["peer-recovery"], ["peer-outage", "peer-outage"]):
                with self.subTest(peer=peer, remaining=remaining), self.assertRaisesRegex(ValueError, "peer"):
                    verify(peers | {peer: peers[peer] | dict(checks=remaining)})

    def test_duplicate_peer_key_in_smoke_file(self):
        path = Path(self.enterContext(tempfile.TemporaryDirectory()), "smoke.json")
        path.write_text('{"peers":{"rates/rates":{}, "rates/rates":{}}}')
        with self.assertRaisesRegex(ValueError, "duplicate JSON key"):
            gate["read"](path)

    def test_migration_binds_artifact_role_and_sql(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        source = Path("tests/adoption/testdata/notes")
        key = "notes/notes"
        package = folder / "images" / key / "migration"
        schema = package / "services/notes"
        sql = schema / "migrations"
        sql.mkdir(parents=True)
        executable = package / "migrate"
        executable.write_bytes(b"fixture")
        executable.chmod(0o555)
        digest = gate["digest"]
        inputs = []
        for path in sorted((source / "services/notes/migrations").glob("*.sql")):
            data = path.read_bytes()
            (sql / path.name).write_bytes(data)
            inputs.append(dict(name=path.name, version=int(path.name[:5]), sha256=digest(data)))
        check = (source / "services/notes/verify.sql").read_bytes()
        (schema / "verify.sql").write_bytes(check)
        manifest = dict(owner="notes", target=key, revision="a" * 40, image=digest(b"index"),
                        binary=digest(executable.read_bytes()), check=digest(check),
                        roles=["app"], files=inputs)
        raw = json.dumps(manifest).encode()
        (package / "manifest.json").write_bytes(raw)
        image = dict(revision=manifest["revision"], digest=manifest["image"], migration_manifest=digest(raw))
        target = dict(id=key, role="app")
        scan = dict(subject=manifest["binary"])

        def verify(command=target, artifact=image, migrator=scan):
            files = gate["inventory"](folder)
            paths = gate["check_migration"](folder, files, command, artifact, {}, migrator, None, root=source)
            self.assertEqual(paths, files.keys())

        verify()
        for change in (dict(command=target | {"role": "worker"}),
                       dict(artifact=image | {"digest": digest(b"other")}),
                       dict(artifact=image | {"migration_manifest": digest(b"other")}),
                       dict(migrator=dict(subject=digest(b"other")))):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "migration package"):
                verify(**change)
        with (sql / inputs[0]["name"]).open("ab") as stream:
            stream.write(b"\n")
        with self.assertRaisesRegex(ValueError, "SQL hash"):
            verify()


if __name__ == "__main__":
    unittest.main()
