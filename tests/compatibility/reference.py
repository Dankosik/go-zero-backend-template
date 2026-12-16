"""First-release loopback fixtures, independent of the Git comparison base."""
from contextlib import ExitStack
import hashlib
from http.client import HTTPConnection
import json
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time


FROZEN = Path(__file__).parent / "testdata"
PROTO = Path("rates/v1/rates.proto")
COMMANDS = ("quotes", "rates", "standalone")
VERSIONS = ("old", "tested", "additive")


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def run(*args, cwd=None):
    subprocess.run(args, cwd=cwd, check=True, stdout=sys.stderr)


def insert(source, marker, extra):
    if source.count(marker) != 1:
        raise ValueError(f"Review additive fixture at {marker!r}")
    return source.replace(marker, marker + extra)


def build(root, version):
    root.mkdir()
    flags = []
    schema = Path("api/proto") / PROTO
    if version != "tested":
        schema = root / "api/proto" / PROTO
        schema.parent.mkdir(parents=True)
        old = version == "old"
        proto = ((FROZEN if old else Path("api/proto")) / PROTO).read_text()
        replacements = {}
        for file, snapshot, message in (
            ("services/quotes/internal/clients/rates.go", "client/rates.go", "GetRateRequest"),
            ("services/rates/internal/logic/getratelogic.go", "server/getratelogic.go", "GetRateResponse"),
        ):
            if old:
                replacements[file] = str(FROZEN / snapshot)
            else:
                proto = insert(proto, "message " + message + " {", "\n  optional string fixture_note = 50001;")
                code = insert(Path(file).read_text(), "ratesv1." + message + "{",
                              'FixtureNote: new("compatibility"), ')
                path = root / Path(file).name
                path.write_text(code)
                replacements[file] = str(path)
        if old:
            replacements["services/standalone/internal/logic/doublelogic.go"] = str(
                FROZEN / "standalone/doublelogic.go")
        schema.write_text(proto)
        run("protoc", "--proto_path=api/proto", "--go_out=.", "--go_opt=module=example.com/backend",
            "--go-grpc_out=.", "--go-grpc_opt=module=example.com/backend", PROTO, cwd=root)
        for binding in ("rates.pb.go", "rates_grpc.pb.go"):
            path = Path("internal/gen/ratesv1", binding)
            replacements[str(path)] = str(root / path)
        overlay = root / "overlay.json"
        overlay.write_text(json.dumps({"Replace": replacements}))
        flags.append("-overlay=" + str(overlay))
    run("go", "build", "-mod=readonly", "-trimpath", "-buildvcs=false", *flags, "-o", str(root) + "/",
        *(f"./services/{name}/cmd/{name}" for name in COMMANDS))
    return digest(schema)


def configure(root, version, ports):
    artifacts = {}
    for name in COMMANDS:
        config = root / (name + ".yaml")
        source = FROZEN if version == "old" else Path("services", name, "etc")
        data = (source / config.name).read_text()
        for field, listener in (("ListenOn", name), ("  Target", "rates")):
            if field == "  Target" and name != "quotes":
                continue
            data, count = re.subn(rf"(?m)^{field}: 127\.0\.0\.1:\d+$",
                                  f"{field}: 127.0.0.1:{ports[listener]}", data)
            if count != 1:
                raise ValueError(f"Expected one loopback {field} in {name}")
        config.write_text(data)
        artifacts[name] = dict(binary=digest(root / name), config=digest(config))
    return artifacts


def stop(process):
    if process.returncode is not None:
        return
    process.terminate()
    try:
        if process.wait(timeout=8) != 0:
            raise RuntimeError(f"Unexpected exit {process.returncode} from {process.args[0]}")
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
        raise


def request(port, path, body=None):
    conn = HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        conn.request("GET" if body is None else "POST", path, body, {"Content-Type": "application/json"})
        response = conn.getresponse()
        return response.status, response.headers.get_content_type(), response.read()
    finally:
        conn.close()


def ready(port, status):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            if request(port, "/readyz")[0] == status:
                return
        except ConnectionRefusedError:
            pass
        time.sleep(0.05)
    raise RuntimeError(f"Readiness did not reach {status}")


def verify(port, path, body, expected, code=200):
    status, media, raw = request(port, path, body)
    if status != code or media != ("application/json" if code == 200 else "application/problem+json"):
        raise ValueError(f"{path} expected {code}, got {status} {media}")
    value = json.loads(raw)
    if code != 200:
        if set(value) != {"status", "code", "title"} or value["status"] != code or not value["title"]:
            raise ValueError(f"{path} changed the public problem shape")
        value = value["code"]
    if json.dumps(value, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise ValueError(f"{path} changed a frozen response")


def exercise(work, versions, ports):
    active = {}
    pairs, standalone = [], []
    with ExitStack() as stack:
        def switch(name, version):
            if name in active:
                stop(active[name])
                if name == "rates":
                    ready(ports["quotes"], 503)
            root = work / version
            config = root / (name + ".yaml")
            if versions[version]["artifacts"][name] != dict(binary=digest(root / name), config=digest(config)):
                raise ValueError(f"{version}/{name} changed after assembly")
            process = subprocess.Popen([root / name, "-f", config], cwd=root,
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            stack.callback(stop, process)
            active[name] = process

        api = ports["standalone"]
        for version in ("old", "tested", "old"):
            switch("standalone", version)
            ready(api, 200)
            verify(api, "/v1/double", '{"value":5}', {"result": 10})
            verify(api, "/v1/double", '{"value":0}', {"result": 0})
            verify(api, "/v1/double", "{}", "invalid_request", 400)
            verify(api, "/v1/double", None, "method_not_allowed", 405)
            standalone.append(version)

        api = ports["quotes"]
        switch("rates", "old")
        switch("quotes", "old")
        client = server = "old"
        for new_client, new_server in (
            ("old", "old"), ("old", "tested"), ("tested", "tested"), ("tested", "old"),
            ("old", "old"), ("old", "additive"), ("additive", "additive"), ("additive", "old"), ("old", "old"),
        ):
            if client != new_client:
                switch("quotes", new_client)
            if server != new_server:
                switch("rates", new_server)
            client, server = new_client, new_server
            ready(api, 200)
            verify(api, "/v1/quotes", '{"source":"remote","tier":"priority","amount_cents":12345}',
                   dict(source="remote", tier="priority", amount_cents=12345, rate_bps=250, fee_cents=308))
            verify(api, "/v1/quotes", '{"source":"local","tier":"free","amount_cents":0}',
                   dict(source="local", tier="free", amount_cents=0, rate_bps=0, fee_cents=0))
            verify(api, "/v1/quotes", '{"source":"remote","tier":"priority"}', "invalid_request", 400)
            verify(api, "/v1/quotes", None, "method_not_allowed", 405)
            pairs.append(dict(client=client, server=server, status="pass"))
    return dict(status="pass", source="fixture", versions=versions, pairs=pairs, standalone=standalone,
                rollback="restored original binaries and configuration on loopback")


def matrix(work):
    versions = {v: dict(schema=build(work / v, v)) for v in VERSIONS}
    run("buf", "breaking", ".", "--against", work / "old/api/proto",
        "--config", '{"version":"v2","breaking":{"use":["FILE"]}}', cwd=work / "additive/api/proto")
    with ExitStack() as stack:
        ports = {}
        for name in COMMANDS:
            sock = stack.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            ports[name] = sock.getsockname()[1]
        for version in VERSIONS:
            versions[version]["artifacts"] = configure(work / version, version, ports)
        for name in ("quotes", "rates"):
            binaries = {versions[v]["artifacts"][name]["binary"] for v in ("old", "tested")}
            if versions["additive"]["artifacts"][name]["binary"] in binaries:
                raise ValueError(f"{name} did not link the additive bindings")
    return exercise(work, versions, ports)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        print(json.dumps(matrix(Path(directory))))
