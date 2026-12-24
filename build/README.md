# Build and run container images

[ADR 010](../docs/decisions/010-build.md) · [Backend handoff](../docs/decisions/007-release.md) · [Release guide](../docs/operations/release.md) · [Developer workflow](../docs/development/README.md)

Use the single [Dockerfile](Dockerfile) and [`.dockerignore`](../.dockerignore) for every Go command in the repository or in an adopted product module. All runtime images run as `65532:65532` with `ENTRYPOINT ["/app"]` and **no default `CMD`**, so servers, workers, migrators and recovery commands each receive only the arguments their own contract expects.

## Quick check in this repository

Run the image check from the repository root.

```sh
bash dev/smoke_image.sh
```

To run Standalone in the foreground, pass the mounted configuration path explicitly. Use Ctrl+C to stop the server.

```sh
docker build -f build/Dockerfile -t standalone .
docker run --rm --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network none \
  --mount "type=bind,src=$PWD/examples/standalone/etc/standalone.yaml,dst=/config/service.yaml,readonly" \
  standalone -f /config/service.yaml
```

The default `TARGET` is `./examples/standalone/cmd/standalone`. [`dev/smoke_image.sh`](../dev/smoke_image.sh) uses the [HTTP probes](../tests/fixtures/probe/testdata/images/smoke_test.go) to check these images.

1. **Standalone** (`./examples/standalone/cmd/standalone`): user `65532:65532`, `ENTRYPOINT ["/app"]`, empty `CMD`, read-only `/config/service.yaml` mount, HTTP probe responses, log redaction and clean `SIGTERM` exit (`exited 0 false`).
2. **One-shot migrator** (`./examples/invitations/cmd/migrate`): `--plan`, `--check` and zero-argument launch without `--entrypoint` (exits `1` with `postgres_config` rather than `2` / `migration_usage`, confirming no `-f /config/service.yaml` default is passed).
3. **Representative RPC pair** (`./examples/rpc/quotes/cmd/quotes` calling `./examples/rpc/rates/cmd/rates`): shared isolated loopback namespace (`--network none` on `quotes`, `--network container:<quotes>` on `rates`), readiness recovery across gRPC health checks, unary `GetRate` request returning `{"source":"remote","tier":"priority","amount_cents":12345,"rate_bps":250,"fee_cents":308}`, invalid-request rejection, peer-loss `503` detection and clean `SIGTERM` exits on both containers.

## Independent product layout and `goctl` regeneration

Place each service in `services/<name>/` inside the product module, with shared library packages under root `internal/platform/`:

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

Why `services/<name>/` is the supported product layout:

* **Root (`.`)** mixes service-private `internal/{handler,types,svc}` beside shared `internal/platform/` and cannot host a second HTTP contract without colliding `routes.go`/`types.go`.
* **`cmd/<name>/`** as a `goctl --dir` target puts `internal/` inside `cmd/<name>/internal/`, hiding `svc` and `types` from sibling commands (`cmd/worker`, `cmd/migrate`, `cmd/mail-recover`) under Go's `internal` visibility rules.
* **`services/<name>/`** isolates each service's `internal/` tree, lets all commands under `services/<name>/cmd/*` share `services/<name>/internal/*` and root `internal/platform/*`, keeps `migrations/` and `verify.sql` in the service root for `migrate`, and scales from one service to many.

### Copy build files and regenerate HTTP bindings in a product module

Copy `build/Dockerfile` and `.dockerignore` from this repository into the product root. Match the `golang:<version>-bookworm` builder image in `build/Dockerfile` to the `go` directive in the product's `go.mod`.

After changing `services/appointments/appointments.api`, set `name=appointments` and `svc=services/appointments` in Bash at the product root. Follow [Regenerate HTTP routes and types](../docs/development/README.md#regenerate-http-routes-and-types). The recipe stages goctl in a temporary module and copies only `internal/handler/routes.go` and `internal/types/types.go` after both are available. The product keeps its handwritten handlers, configuration and commands.

## Build context rules (`.dockerignore`)

[`.dockerignore`](../.dockerignore) starts with `**` and allows only `go.mod`, `go.sum`, `internal/**`, `services/**`, `examples/**` and `cmd/**`. Everything inside `services/<name>/internal/...` — including `go:embed` mail templates under `templates/` — enters the builder stage. Tests (`*_test.go`), `testdata/`, `etc/`, `integration/`, dotfiles/dotdirs (`**/.*`), logs (`*.log`) and key, certificate, password, secret and env files (`*.key`, `*.pem`, `*.crt`, `*.p8`, `*.p12`, `*.pfx`, `*.pass`, `*.secret`, `*.env`, `*.env.*`) stay excluded.

Keep runtime configuration, TLS private keys, CA bundles, database/provider secrets and operator approval files outside the source tree and mount them read-only at runtime.

## Build product images

Build every process from the product root with the same command (no extra Dockerfile or `--target` flag):

```sh
docker build -f build/Dockerfile --build-arg TARGET=./services/appointments/cmd/api -t appointments-api:local .
docker build -f build/Dockerfile --build-arg TARGET=./services/appointments/cmd/worker -t appointments-worker:local .
docker build -f build/Dockerfile --build-arg TARGET=./services/appointments/cmd/migrate -t appointments-migrate:local .
docker build -f build/Dockerfile --build-arg TARGET=./services/appointments/cmd/mail-recover -t appointments-mail-recover:local .
```

Inspect each built image before handing it over to verify `65532:65532`, `ENTRYPOINT ["/app"]`, empty `CMD` and its immutable image ID:

```sh
docker image inspect -f '{{.ID}} user={{.Config.User}} entrypoint={{json .Config.Entrypoint}} cmd={{json .Config.Cmd}}' \
  appointments-api:local
```

## Process matrix

The image supplies no arguments. With no arguments the migrator applies local migrations. The Invitations API and mail recovery command require `-f`. The [worker](../examples/invitations/jobs/cmd/worker/main.go) defaults to `examples/invitations/jobs/cmd/worker/worker.yaml`, Standalone to `examples/standalone/etc/standalone.yaml` and the RPC examples to `examples/rpc/<name>/etc/<name>.yaml`. Those files are absent from the runtime image. Pass the mounted paths explicitly.

| Process | `TARGET` | Container args | Working dir and read-only mounts | Env vars | Health and shutdown |
| --- | --- | --- | --- | --- | --- |
| Protected API | `./services/<name>/cmd/api` | `-f /config/api.yaml` | `/config` (YAML, TLS cert/key, CA, app password file) | None (`PG*` forbidden) | HTTPS `GET /livez`, `GET /readyz`; `SIGTERM` drains and exits `0` |
| Mail worker | `./services/<name>/cmd/worker` | `-f /config/worker.yaml` | `/config` (YAML, CA, worker password file, Resend sending key file); templates compiled via `go:embed` | None (`PG*` forbidden) | Active River leader and delivery rows in PG; `SIGTERM` soft-stops, drains and exits `0` |
| Migrator (local) | `./services/<name>/cmd/migrate` | *(none)*, `--plan`, or `--check` | `-w /work`, `/work/migrations` and `/work/verify.sql` (plus extension dir if split), `/config` (CA, migrator password file) | `DATA_ADDRESS`, `DATA_CA_FILE`, `DATA_PASSWORD_FILE` | One-shot; prints `applied=<N>` on stdout and exits `0` (`applied=0` on repeat) |
| Migrator (release) | `./services/<name>/cmd/migrate` | `--release <rev> <img_digest> <manifest_digest>` | `-w /work`, `/work/migrations`, `/work/verify.sql`, `/work/manifest.json`, `/config` (CA, migrator password file) | `DATA_ADDRESS`, `DATA_CA_FILE`, `DATA_PASSWORD_FILE` | One-shot; verifies digests and `verify.sql`, prints `applied=<N>` and exits `0` |
| Mail recovery | `./services/<name>/cmd/mail-recover` | `-f /config/recover.yaml` | `/config` (YAML, CA, worker password file, optional read-only operator mail key), `/private/approval.json` (`0400`/`0600` owned by `65532:65532`, read-only) | None (`PG*` forbidden) | One-shot; prints JSON report on stdout, diagnostics on stderr, exits `0` |
| Standalone (example) | `./examples/standalone/cmd/standalone` | `-f /config/service.yaml` | `/config/service.yaml` | None | Loopback HTTP `/livez`, `/readyz`; `SIGTERM` exits `0` |
| RPC server (`rates`) | `./examples/rpc/rates/cmd/rates` | `-f /config/rates.yaml` | `/config/rates.yaml` (plus mTLS certs for protected RPC) | None | gRPC `grpc.health.v1.Health/Check`; `SIGTERM` exits `0` |
| RPC caller (`quotes`) | `./examples/rpc/quotes/cmd/quotes` | `-f /config/quotes.yaml` | `/config/quotes.yaml` | None | HTTP `/livez`, `/readyz` (tracks peer health); `SIGTERM` exits `0` |

## Run hardened containers

Always run containers with `--read-only --cap-drop=ALL --security-opt=no-new-privileges` and read-only mounts readable by UID/GID `65532`. Set `PRODUCT_NET` to the product network and `MIGRATOR_CONFIG`, `API_CONFIG`, `WORKER_CONFIG` and `RECOVER_CONFIG` to the absolute host configuration directories for the processes you run.

### 1. Run migrations before granting runtime `CONNECT`

Mount only `migrations/` and `verify.sql` (and `manifest.json` in release mode) at `-w /work`. No `--entrypoint` override is needed:

```sh
# Inspect migration plan (no database required)
docker run --rm --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network none appointments-migrate:local --plan

# Local / staging migration run (no manifest.json in /work)
docker run --rm --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network "${PRODUCT_NET:?}" \
  -w /work \
  --mount "type=bind,src=$PWD/services/appointments/migrations,dst=/work/migrations,readonly" \
  --mount "type=bind,src=$PWD/services/appointments/verify.sql,dst=/work/verify.sql,readonly" \
  --mount "type=bind,src=${MIGRATOR_CONFIG:?},dst=/config,readonly" \
  -e DATA_ADDRESS=postgres:5432 \
  -e DATA_CA_FILE=/config/ca.crt \
  -e DATA_PASSWORD_FILE=/config/migrator.pass \
  appointments-migrate:local
```

For release mode, place the operator-approved `manifest.json` in the read-only `/work` bundle and append `--release "$REVISION" "$IMAGE_DIGEST" "$MANIFEST_DIGEST"` after the image name. See [PostgreSQL migration contract](../internal/platform/postgres/migrate/README.md#release-mode).

### 2. Start API and worker after migration and `GRANT CONNECT`

```sh
docker run -d --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network "${PRODUCT_NET:?}" \
  --mount "type=bind,src=${API_CONFIG:?},dst=/config,readonly" \
  appointments-api:local -f /config/api.yaml

docker run -d --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network "${PRODUCT_NET:?}" \
  --mount "type=bind,src=${WORKER_CONFIG:?},dst=/config,readonly" \
  appointments-worker:local -f /config/worker.yaml
```

### 3. Run operator mail recovery with a private approval file

For `inspect`, mount only `recover.yaml`, the PostgreSQL CA and worker password under `/config`. Omit both `Mail` and `OperatorMail`. The [recovery command](../internal/platform/mail/recover/resendcmd/command.go) needs no provider key for this operation. Use the actual database owner, TLS hostname and operator identity in `recover.yaml`.

```yaml
Postgres:
  Address: postgres:5432
  Database: appointments
  User: appointments_worker
  PasswordFile: /config/worker.pass
  CAFile: /config/ca.crt
  MaxConns: 2
Operator: oncall-1
ApprovalFile: /private/approval.json
```

Set `APPROVAL_FILE` to the approved JSON on the host. Use a fresh decision ID, the actual delivery ID and an actor matching `Operator`.

```json
{
  "decision_id": "10000000-0000-4000-8000-000000000001",
  "delivery_id": "20000000-0000-4000-8000-000000000002",
  "action": "inspect",
  "actor": "oncall-1",
  "reason": "triage unresolved delivery"
}
```

The [loader](../internal/platform/recovery/config.go) rejects any group or other permission bits, including `0440`. Verify that the mounted regular file is readable by UID `65532` with mode `0400` or `0600`. On a Linux Docker host without UID remapping, an administrator can stage the file in a fresh private directory and bind it read-only.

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

Retain the original approval and report under the operator's audit policy. See [mail recovery](../internal/platform/mail/recover/README.md) for other actions and their credential requirements.

### 4. Run the representative local RPC pair (`quotes` and `rates`)

Both [RPC examples](../examples/rpc/README.md) require `Profile: local` (`127.0.0.1`), so share one isolated `--network none` namespace without publishing ports:

```sh
docker build -f build/Dockerfile --build-arg TARGET=./examples/rpc/rates/cmd/rates -t rpc-rates:local .
docker build -f build/Dockerfile --build-arg TARGET=./examples/rpc/quotes/cmd/quotes -t rpc-quotes:local .

quotes=$(docker run -d --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network none \
  --mount "type=bind,src=$PWD/examples/rpc/quotes/etc/quotes.yaml,dst=/config/quotes.yaml,readonly" \
  rpc-quotes:local -f /config/quotes.yaml)

rates=$(docker run -d --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network "container:$quotes" \
  --mount "type=bind,src=$PWD/examples/rpc/rates/etc/rates.yaml,dst=/config/rates.yaml,readonly" \
  rpc-rates:local -f /config/rates.yaml)
printf 'Quotes %s\nRates %s\n' "$quotes" "$rates"
```

When finished, run `docker stop "$rates" "$quotes"` and `docker rm "$rates" "$quotes"` in the same shell.

For cross-host or cross-container production RPC, use mTLS (`peer.NewTLSServer` and `rpcclient.ConnectTLS`) with separate per-service certificates and allowed peer identities instead of `Profile: local`.

## What stays with the product vs infrastructure owner

* **Product repository owns:** module layout (`services/<name>/`), Go version in `go.mod` and matching builder image digest in `build/Dockerfile`, `.api`/`.proto` contracts and regenerated bindings, `go:embed` templates, process inventory (`TARGET` list), SQL migrations and `verify.sql`, non-secret configuration templates, application dashboards/alerts, and verification of its own images before handoff.
* **Infrastructure / deployment owner owns:** container registry, multi-arch release builds, image digests/signing/SBOM/provenance and vulnerability scans, PostgreSQL/broker/IdP provisioning, SCRAM passwords, TLS certificates, OIDC realm and Resend domain/keys, private `0400`/`0600` secret/approval injection for UID `65532`, ingress/network policy, `manifest.json` approval for `--release` migrations, rollout order, grace periods (`terminationGracePeriodSeconds` above `ShutdownWaitMillis` + ingress drain), backups and live environment verification. See [ADR 007](../docs/decisions/007-release.md) and [Backend handoff](../docs/operations/release.md).
