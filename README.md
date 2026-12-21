# Go Zero Backend Template

Reusable Go implementations of common backend problems, designed for an AI agent to take into an independent product. Start with a real user action, choose the necessary components and write the product’s business logic. A monolith and a set of microservices can use the same technical patterns.

**Start here** · [Product vision](docs/vision.md) · [Capability catalog](internal/platform/README.md) · [Pattern examples](docs/patterns/README.md) · [Roadmap](docs/roadmap.md)

## Product direction

An agent should be able to copy the relevant source, configuration, SQL and tests, then connect them with ordinary Go. The product owns its copy. Prefer go-zero where it helps and use native library APIs directly. Keep common technical policy in shared packages inside the product.

For example, sending a confirmation after a database write can use one PostgreSQL transaction and a River job. If another service must react independently, add [Outbox](internal/platform/outbox/README.md), JetStream and [Inbox](internal/platform/inbox/README.md). A simple HTTP service needs none of those dependencies.

The backend deliverable includes the server code, client contract, buildable images and application-specific settings. Frontend development and infrastructure deployment are separate responsibilities. See [source ownership](docs/decisions/003-distribution.md) and [handoff](docs/decisions/007-release.md).

## What works today

Try local REST, the Quotes → Rates RPC pair, [data checks](tests/data.md) with PostgreSQL and optional Valkey, or the [Messaging rehearsals](tests/messaging.md) with River and JetStream. Keep anonymous operations on an isolated development machine. See [current capabilities and gaps](docs/roadmap.md#current-state) before relying on an integration.

The custom exporter and installer still exist. The [simplification plan](docs/roadmap.md#simplify-the-existing-template) retires them while keeping standard contract generation. The commands below describe this checkout.

## First request

Use Go 1.27.5 from the repository root. The first build downloads Go modules. Generated code is committed.

```sh
git clone https://github.com/Dankosik/go-zero-backend-template.git
cd go-zero-backend-template
go build ./...
go test -count=1 ./...
go run ./services/standalone/cmd/standalone
```

In another terminal run the following. Expect `{"result":10}`.

```sh
curl -sS -H 'Content-Type: application/json' --data '{"value":5}' http://127.0.0.1:8082/v1/double
```

## Call a peer

Run each command in its own terminal from the repository root.

```sh
go run ./services/rates/cmd/rates
```

```sh
go run ./services/quotes/cmd/quotes
```

Quotes uses a generated client on one zrpc connection to Rates at `127.0.0.1:8081`. No registry, container or collector is required.

```sh
curl -i http://127.0.0.1:8080/readyz
curl -sS -H 'Content-Type: application/json' \
  --data '{"source":"remote","tier":"priority","amount_cents":12345}' \
  http://127.0.0.1:8080/v1/quotes
```

```json
{"source":"remote","tier":"priority","amount_cents":12345,"rate_bps":250,"fee_cents":308}
```

Stop Rates with Ctrl-C. The paid lookup returns 503 while Rates is unavailable. Try the same route with a local calculation.

```sh
curl -i -H 'Content-Type: application/json' \
  --data '{"source":"local","tier":"free","amount_cents":0}' \
  http://127.0.0.1:8080/v1/quotes
```

Restart Rates and wait for readiness to return 200. Stop processes with Ctrl-C. See the [wire contract](api/foundation.md), [developer guide](docs/development/README.md) and [local verification](tests/foundation.md).

## Create a product

Follow the [source adoption guide](docs/development/README.md#use-a-pattern-in-a-product). Choose the problem first, then take the relevant source, configuration and tests into your own module.

| I need to… | Start with | Verify |
| --- | --- | --- |
| Store a change safely | [PostgreSQL](internal/platform/postgres/README.md) and [request idempotency](internal/platform/idempotency/README.md) | [Concurrent edits and lost replies](tests/data.md#atomic-edits) |
| Run work after a restart | [River jobs](internal/platform/jobs/README.md) | [A delayed task without a broker](tests/adoption/testdata/messaging/services/orders/internal/expiryworker/README.md) |
| Notify another service after commit | [Outbox](internal/platform/outbox/README.md) and [Inbox](internal/platform/inbox/README.md) | [Delivery and redelivery](tests/e2e/README.md) |
| Speed up display reads | [Cache-aside](internal/platform/cache/README.md) | [Stale reads and fallback](tests/data.md#optional-display) |

<details>
<summary>Run the existing exporter and image checks</summary>

GitHub's **Use this template** copies the entire reference checkout, including the example services. To export a clean product use Go and Git from the clone above. Pick a new destination outside this repository. If you have Just, `just new-project example.org/measure ../measure` runs the same exporter.

```sh
go run ./dev/generator new-project example.org/measure ../measure
cd ../measure
```

Review `mise.toml`, `mise.lock` and the Just recipes in the product. With mise, Bash and standard Unix utilities, install Go, Just and the checked goctl build for one API. The first install needs access to dependencies.

```sh
mise trust
mise install --locked go just
export PATH="$(mise bin-paths go just | paste -sd: -):$PATH"
just tools --api
just add-service solo api
just check
go run ./services/solo/cmd/solo
```

Send the first request above to port 8080. A timer worker needs only Go and its modules. `just check` uses the tools required by all services and event schemas in the product. Follow the product guide before adding [RPC](dev/templates/product.md#add-a-pair-or-a-worker) or [event schemas](dev/templates/product.md#add-an-event-schema).

## Choose data integrations

Choose the files for a **new** product at export. Each process still owns its configuration, startup and shutdown. An ordinary API can coexist with a database-backed service without credentials or network access to its stores.

| Export options | Installed components |
| --- | --- |
| None | Stateless service tools and local checks |
| `--postgres` | PostgreSQL constructor, provisioning SQL, Goose tool, migration policy and release packaging |
| `--cache` | Valkey configuration and the direct go-redis client. No migration tool |
| `--postgres --cache` | Both integrations, independently wired per command |
| `--idempotency` | PostgreSQL, request key validation and a receipt migration |
| `--jobs` | PostgreSQL, River, worker grants and a scheduled work scaffold |
| `--outbox` | Jobs, event encoding, transactional enqueue and a separate JetStream relay |
| `--inbox` | PostgreSQL, JetStream subscriber, quarantine and reconciliation. Add `--outbox` for required publications |

Select resources again on each service. See the [durable command walkthrough](dev/templates/product.md#add-a-durable-command) for owner-supplied handlers, grants, verification queries and smoke probes. For an edited product, [preview the installation](dev/component.md) from a trusted starter revision.

### Add a database to one service

From the template checkout run `just new-project example.org/library ../library --postgres`. This includes the PostgreSQL constructor, provisioning SQL and migration command. Create the API as above and edit its configuration, ServiceContext, logic and SQL. Other commands keep their own resource requirements.

Follow the [product instructions](dev/templates/product.md#select-postgresql) to set up a new local database. To exercise a complete example on disposable storage run the [data checks](tests/data.md) from the template. The example stays in the test suite.

### Add a display cache

Use `just new-project example.org/library ../library --postgres --cache` to install both integrations or choose only `--cache`. The [product guide](dev/templates/product.md#select-a-cache) describes setup. A [public display](internal/platform/cache/README.md) can tolerate short staleness. Use a separate authoritative operation for current state.

## Check a service image

Image and smoke commands also use jq and a local Docker daemon with Buildx and Compose.

```sh
mise install --locked jq
export PATH="$(mise bin-paths jq | paste -sd: -):$PATH"
just list-targets --json
just build solo
just smoke solo
```

The [smoke check](deploy/README.md) builds a non-root image, exercises real requests on a private loopback network and verifies termination. For a configured data command, the same recipe creates disposable stores and runs the migration job in isolation. From this template checkout use `just smoke standalone` or `just smoke quotes`. See [PR verification profiles](.github/workflows/README.md) and [offline candidates](docs/operations/release.md). No registry credentials or production deployment are included.

</details>

## Find the right guide

| Question | Read |
| --- | --- |
| Who owns the behavior? | [Architecture](docs/architecture/README.md) · [Decisions](docs/decisions/README.md) · [Technology choices](docs/technology.md) |
| What does failure look like? | [Focused examples](services/README.md) · [Verification plan](tests/README.md) · [Recovery](docs/operations/README.md) |
| How are bindings and commands built? | [Contracts](api/README.md) · [Tools](dev/README.md) · [Developer workflow](docs/development/README.md) |
| What can we verify before handoff? | [Images](build/README.md) · [Isolated tests](deploy/README.md) · [CI](.github/workflows/README.md) · [Security](SECURITY.md) |
| How should an agent work here? | [Project principles](AGENTS.md) · [Contributing](docs/development/contributing.md) · [Changelog](CHANGELOG.md) |
