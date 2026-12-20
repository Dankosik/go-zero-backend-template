# Go Zero Backend Template

Build Go backends with go-zero and tested implementations of common microservice patterns. Start with what a user needs to do. AI agents can assemble services from shared packages in one Go module. Each service owns its data, business rules and release schedule.

**New here?** Read the [product vision](docs/vision.md) to see how a team could build invitations, then reuse the same components for bookings. See the [roadmap](docs/roadmap.md#current-state) for what has been demonstrated. To try the code, [run a request](#first-request) or [create a clean product](#create-a-product).

**Working today** — local REST, unary zrpc, service scaffolding, pinned generation, independent images, [repository verification](tests/repository.md) and optional [PostgreSQL](internal/platform/postgres/README.md) and [Valkey](internal/platform/redis/README.md) integrations. The [data checks](tests/data.md) exercise one service through concurrent edits, schema changes, outages and process replacement. [Messaging](tests/messaging.md) adds local durable jobs and a disposable event delivery rehearsal. Keep anonymous operations on an isolated development machine.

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

## Product direction

Selecting [Outbox](internal/platform/outbox/README.md) should bring the migration, publisher, recovery procedure, diagnostics and failure tests together. Today the [generated product](dev/templates/product.md#add-a-durable-command) still asks the developer to implement publication authorization and verify the effect. An unrelated HTTP-only service can run without the database or broker.

| Output | What the developer gets |
| --- | --- |
| **Clean product** | A chosen module path, local profiles, service scaffolding, generators, checks, images and source metadata. Select storage, cache and messaging at export. No sample shop or credentials. |
| **Reference system** | Today the standalone calculation and quote pair demonstrate local and remote behavior. The [shop](services/README.md) is a later milestone. |

## Start with a decision

| I want to… | Read |
| --- | --- |
| Implement the first release with reviewed versions and trade-offs | [Technology decision register](docs/technology.md) |
| Understand what belongs in go-zero, the template and my service | [Architecture and ownership](docs/architecture/README.md) |
| See how a team starts, extends and upgrades a product | [Developer workflow](docs/development/README.md) |
| Find the right infrastructure component | [Module catalog](internal/platform/README.md) |
| Select a reliability pattern | [Pattern catalog](docs/patterns/README.md) |
| Follow an order through failures and recovery | [Reference services](services/README.md) |
| Define compatible HTTP, RPC and event contracts | [Contract ownership](api/README.md) |
| Understand generation and file ownership | [Generator design](dev/README.md) |
| Build, run and verify a release | [Images](build/README.md) · [Local environments](deploy/README.md) · [CI](.github/workflows/README.md) · [Tests](tests/README.md) |
| Prepare for real traffic | [Security](SECURITY.md) · [Operations](docs/operations/README.md) |
| Find the reasons behind the choices | [Decision records](docs/decisions/README.md) · [Prior experiments](docs/decisions/evidence.md) |
| Decide what to implement next | [Roadmap and acceptance criteria](docs/roadmap.md) |
| Maintain the project and track changes | [Contributor guidance](AGENTS.md) · [Changelog](CHANGELOG.md) |

## Next milestone

The [next milestone](docs/roadmap.md#delivery-order) is a working invitation flow. An administrator signs in through the product, creates an invitation and can retrieve it after a lost reply. The next step is delivery through a mail provider, followed by reuse in a booking product. The [Messaging release gates](tests/messaging-release.md) remain open.
