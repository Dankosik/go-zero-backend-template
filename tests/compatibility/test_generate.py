"""Exercise generation against an edited operation in a disposable module."""

import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class Generate(unittest.TestCase):
    def test_only_publish_bindings(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        shutil.copy("go.mod", root)
        service = root / "examples/invitations"
        shutil.copytree("examples/invitations", service)
        command = [sys.executable, "-IB", Path("dev/generate.py").resolve()]
        source = service / "invitations.api"
        routes = service / "internal/handler/routes.go"
        spec = source.read_text()
        self.assertEqual(spec.count("@handler CreateInvitation"), 1)
        source.write_text(spec.replace("@handler CreateInvitation", "@handler Changed"))

        def snapshot():
            return {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}

        before = snapshot()
        check = subprocess.run([*command, "check", "http"], check=False, cwd=root, capture_output=True)
        self.assertNotEqual(check.returncode, 0)
        self.assertIn(b"routes.go", check.stderr)
        self.assertEqual(snapshot(), before)
        subprocess.run([*command, "generate", "http"], cwd=root, check=True)
        self.assertIn(b"ChangedHandler", routes.read_bytes())
        self.assertEqual(snapshot(), before | {routes: routes.read_bytes()})
        subprocess.run([*command, "check", "http"], cwd=root, check=True)
