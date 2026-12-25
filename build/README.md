# Build and run container images

[ADR 010](../docs/decisions/010-build.md) · [Backend handoff](../docs/decisions/007-release.md) · [Release guide](../docs/operations/release.md) · [Developer workflow](../docs/development/README.md)

Use the single [Dockerfile](Dockerfile) and [`.dockerignore`](../.dockerignore) for every Go command here or in adopted product modules. Every runtime image runs as `65532:65532` with `ENTRYPOINT ["/app"]` and empty `CMD`—pass CLI flags explicitly without `--entrypoint`.

## Quick check in this repository

Run the 3-image smoke suite from repo root, or run Standalone in the foreground (Ctrl+C to stop):

```sh
bash dev/smoke_image.sh

docker build -f build/Dockerfile -t standalone .
docker run --rm --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network none \
  --mount "type=bind,src=$PWD/examples/standalone/etc/standalone.yaml,dst=/config/service.yaml,readonly" \
  standalone -f /config/service.yaml
```

Default `TARGET` is `./examples/standalone/cmd/standalone`. [`dev/smoke_image.sh`](../dev/smoke_image.sh) runs [HTTP probes](../tests/fixtures/probe/testdata/images/smoke_test.go) on three images:

1. **Standalone** (`./examples/standalone/cmd/standalone`): `65532:65532`, `ENTRYPOINT ["/app"]`, empty `CMD`, read-only `/config/service.yaml`, HTTP probes, log redaction, and clean `SIGTERM` exit (`exited 0 false`).
2. **Migrator** (`./examples/invitations/cmd/migrate`): `--plan`, `--check`, and zero-arg launch (exits `1` with `postgres_config`, not `2` / `migration_usage`, proving no `-f /config/service.yaml` default).
3. **RPC pair** (`./examples/rpc/quotes/cmd/quotes` → `./examples/rpc/rates/cmd/rates`): shared loopback namespace (`--network none` on `quotes`, `--network container:<quotes>` on `rates`), gRPC health readiness recovery, unary `GetRate` returning `{"source":"remote","tier":"priority","amount_cents":12345,"rate_bps":250,"fee_cents":308}`, invalid-request rejection, peer-loss `503` detection, and clean `SIGTERM` exits on both.

## Product layout and `goctl` regeneration

Place each service under `services/<name>/` with shared packages in root `internal/platform/`:

```text
.
├── .dockerignore
├── go.mod
├── go.sum
├── build/Dockerfile
├── deploy/postgres.sql
├── internal/platform/...
└── services/<name>/
    ├── <name>.api
    ├── cmd/{api,worker,migrate,mail-recover}/main.go
    ├── internal/{app,handler,svc,types,mailprep/templates,...}
    ├── migrations/
    └── verify.sql
```

* **Root (`.`) fails:** mixes service-private `internal/{handler,types,svc}` with `internal/platform/` and collides `routes.go`/`types.go` on a second HTTP contract.
* **`cmd/<name>/` (`goctl --dir`) fails:** puts `internal/` inside `cmd/<name>/internal/`, hiding `svc`/`types` from sibling commands (`cmd/worker`, `cmd/migrate`, `cmd/mail-recover`) under Go `internal` rules.
* **`services/<name>/` works:** isolates per-service `internal/`, lets `services/<name>/cmd/*` share `services/<name>/internal/*` and `internal/platform/*`, keeps `migrations/` and `verify.sql` at service root, and scales to many services.

**Copy & regenerate:** Copy `build/Dockerfile` and `.dockerignore` to product root; match `golang:<version>-bookworm` in `build/Dockerfile` to `go.mod`'s `go` directive. After editing `services/appointments/appointments.api`, set `name=appointments` and `svc=services/appointments` in Bash at product root and follow [Regenerate HTTP routes and types](../docs/development/README.md#regenerate-http-routes-and-types) (stages `goctl` in a temp module, copies only `internal/handler/routes.go` and `internal/types/types.go` once both exist, keeping handwritten handlers/config/commands).

## Build context (`.dockerignore`)

[`.dockerignore`](../.dockerignore) starts with `**`, allowing only `go.mod`, `go.sum`, `internal/**`, `services/**`, `examples/**`, `cmd/**` (including `go:embed` templates under `services/<name>/internal/.../templates/`). Excluded: `*_test.go`, `testdata/`, `etc/`, `integration/`, `**/.*`, `*.log`, `*.key`, `*.pem`, `*.crt`, `*.p8`, `*.p12`, `*.pfx`, `*.pass`, `*.secret`, `*.env`, `*.env.*`. Keep runtime config, TLS keys, CA bundles, DB/provider secrets, and approvals outside source and mount read-only.

## Build and inspect product images

Build from product root (no extra Dockerfile or `--target`) and inspect immutable ID and contract before handoff:

```sh
docker build -f build/Dockerfile --build-arg TARGET=./services/appointments/cmd/api -t appointments-api:local .
docker build -f build/Dockerfile --build-arg TARGET=./services/appointments/cmd/worker -t appointments-worker:local .
docker build -f build/Dockerfile --build-arg TARGET=./services/appointments/cmd/migrate -t appointments-migrate:local .
docker build -f build/Dockerfile --build-arg TARGET=./services/appointments/cmd/mail-recover -t appointments-mail-recover:local .

docker image inspect -f '{{.ID}} user={{.Config.User}} entrypoint={{json .Config.Entrypoint}} cmd={{json .Config.Cmd}}' \
  appointments-api:local
```

## Process matrix

Zero args run local migrations; Invitations API and `mail-recover` require `-f`. Default YAML paths in [worker](../examples/invitations/jobs/cmd/worker/main.go) (`examples/invitations/jobs/cmd/worker/worker.yaml`), Standalone (`examples/standalone/etc/standalone.yaml`), and RPC examples (`examples/rpc/<name>/etc/<name>.yaml`) are absent from images—pass mounted paths explicitly.

| Process | `TARGET` | Args | Workdir & read-only mounts | Env | Health & shutdown |
| --- | --- | --- | --- | --- | --- |
| Protected API | `./services/<name>/cmd/api` | `-f /config/api.yaml` | `/config` (YAML, TLS cert/key, CA, app pass) | None (`PG*` forbidden) | HTTPS `GET /livez`, `/readyz`; `SIGTERM` drains, exit `0` |
| Mail worker | `./services/<name>/cmd/worker` | `-f /config/worker.yaml` | `/config` (YAML, CA, worker pass, Resend sending key); `go:embed` templates | None (`PG*` forbidden) | River leader & PG delivery rows; `SIGTERM` soft-stops, drains, exit `0` |
| Migrator (local) | `./services/<name>/cmd/migrate` | *(none)*, `--plan`, `--check` | `-w /work`, `/work/{migrations,verify.sql}` (+ split ext dir), `/config` (CA, migrator pass) | `DATA_ADDRESS`, `DATA_CA_FILE`, `DATA_PASSWORD_FILE` | One-shot; stdout `applied=<N>` (`applied=0` repeat), exit `0` |
| Migrator (release) | `./services/<name>/cmd/migrate` | `--release <rev> <img_digest> <manifest_digest>` | `-w /work`, `/work/{migrations,verify.sql,manifest.json}`, `/config` (CA, migrator pass) | `DATA_ADDRESS`, `DATA_CA_FILE`, `DATA_PASSWORD_FILE` | One-shot; checks digests & `verify.sql`, stdout `applied=<N>`, exit `0` |
| Mail recovery | `./services/<name>/cmd/mail-recover` | `-f /config/recover.yaml` | `/config` (YAML, CA, worker pass, opt. read-only operator mail key), `/private/approval.json` (`0400`/`0600`) | None (`PG*` forbidden) | One-shot; JSON stdout, diagnostics stderr, exit `0` |
| Standalone | `./examples/standalone/cmd/standalone` | `-f /config/service.yaml` | `/config/service.yaml` | None | Loopback HTTP `/livez`, `/readyz`; `SIGTERM` exit `0` |
| RPC (`rates`) | `./examples/rpc/rates/cmd/rates` | `-f /config/rates.yaml` | `/config/rates.yaml` (+ mTLS certs for protected RPC) | None | gRPC `grpc.health.v1.Health/Check`; `SIGTERM` exit `0` |
| RPC (`quotes`) | `./examples/rpc/quotes/cmd/quotes` | `-f /config/quotes.yaml` | `/config/quotes.yaml` | None | HTTP `/livez`, `/readyz` (tracks peer); `SIGTERM` exit `0` |

## Run hardened containers

Pass `--read-only --cap-drop=ALL --security-opt=no-new-privileges` with read-only mounts readable by the runtime user. Set `PRODUCT_NET` and absolute host dirs `MIGRATOR_CONFIG`, `API_CONFIG`, `WORKER_CONFIG`, `RECOVER_CONFIG`.

### 1. Migrations (before granting runtime `CONNECT`)

Mount only `migrations/` and `verify.sql` (plus `manifest.json` in release mode) at `-w /work`:

```sh
docker run --rm --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network none appointments-migrate:local --plan

docker run --rm --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network "${PRODUCT_NET:?}" -w /work \
  --mount "type=bind,src=$PWD/services/appointments/migrations,dst=/work/migrations,readonly" \
  --mount "type=bind,src=$PWD/services/appointments/verify.sql,dst=/work/verify.sql,readonly" \
  --mount "type=bind,src=${MIGRATOR_CONFIG:?},dst=/config,readonly" \
  -e DATA_ADDRESS=postgres:5432 -e DATA_CA_FILE=/config/ca.crt -e DATA_PASSWORD_FILE=/config/migrator.pass \
  appointments-migrate:local
```

Release mode: mount approved `manifest.json` in `/work` and append `--release "$REVISION" "$IMAGE_DIGEST" "$MANIFEST_DIGEST"` ([release mode](../internal/platform/postgres/migrate/README.md#release-mode)).

### 2. API and worker (after migration and `GRANT CONNECT`)

```sh
docker run -d --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network "${PRODUCT_NET:?}" --mount "type=bind,src=${API_CONFIG:?},dst=/config,readonly" \
  appointments-api:local -f /config/api.yaml

docker run -d --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network "${PRODUCT_NET:?}" --mount "type=bind,src=${WORKER_CONFIG:?},dst=/config,readonly" \
  appointments-worker:local -f /config/worker.yaml
```

### 3. Operator mail recovery

See [trust setup](../docs/development/trust.md#4-configure-and-verify-the-mail-worker-and-operator-recovery) for `recover.yaml`/`approval.json` schemas and [mail recovery](../internal/platform/mail/recover/README.md) for actions/keys. For `inspect`, mount only `recover.yaml`, PG CA, and worker password under `/config` (omit `Mail`/`OperatorMail`—[recovery command](../internal/platform/mail/recover/resendcmd/command.go) needs no provider key).

The [loader](../internal/platform/recovery/config.go) rejects group/other mode bits (including `0440`), requiring a regular file mode `0400`/`0600`. On Linux Docker hosts without UID remapping, stage `${APPROVAL_FILE:?}` in a private temp dir and bind read-only (retain approval and report per audit policy):

```sh
(
  set -e
  private=$(mktemp -d) || exit 1
  : "${private:?}"
  trap 'rm -f -- "$private/approval.json"; rmdir -- "$private"' EXIT
  install -o 65532 -g 65532 -m 0400 "${APPROVAL_FILE:?}" "$private/approval.json"
  docker run --rm --read-only --cap-drop=ALL --security-opt=no-new-privileges \
    --network "${PRODUCT_NET:?}" \
    --mount "type=bind,src=${RECOVER_CONFIG:?},dst=/config,readonly" \
    --mount "type=bind,src=$private/approval.json,dst=/private/approval.json,readonly" \
    appointments-mail-recover:local -f /config/recover.yaml
)
```

### 4. Local RPC pair (`quotes` and `rates`)

Both [RPC examples](../examples/rpc/README.md) require `Profile: local` (`127.0.0.1`), sharing one `--network none` namespace without publishing ports:

```sh
docker build -f build/Dockerfile --build-arg TARGET=./examples/rpc/rates/cmd/rates -t rpc-rates:local .
docker build -f build/Dockerfile --build-arg TARGET=./examples/rpc/quotes/cmd/quotes -t rpc-quotes:local .

quotes=$(docker run -d --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network none --mount "type=bind,src=$PWD/examples/rpc/quotes/etc/quotes.yaml,dst=/config/quotes.yaml,readonly" \
  rpc-quotes:local -f /config/quotes.yaml)

rates=$(docker run -d --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network "container:$quotes" --mount "type=bind,src=$PWD/examples/rpc/rates/etc/rates.yaml,dst=/config/rates.yaml,readonly" \
  rpc-rates:local -f /config/rates.yaml)
printf 'Quotes %s\nRates %s\n' "$quotes" "$rates"
```

Clean up in the same shell: `docker stop "$rates" "$quotes" && docker rm "$rates" "$quotes"`. For production cross-host/container RPC, use mTLS (`peer.NewTLSServer`, `rpcclient.ConnectTLS`) with per-service certs and allowed peer identities instead of `Profile: local`.

## Product vs. infrastructure ownership

See [ADR 007](../docs/decisions/007-release.md) and [Backend handoff](../docs/operations/release.md) for product-versus-infrastructure boundaries (registry, signing/SBOM/scans, store/secret provisioning, `manifest.json` approval, rollout order, backups). In Kubernetes, set `terminationGracePeriodSeconds` > `ShutdownWaitMillis` + ingress drain.
