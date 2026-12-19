# Go Zero Backend Template

Build and run independent go-zero services in one Go module. Start with a local HTTP operation, call a typed RPC peer or create a product without reference services.

**Working today** — local REST, unary zrpc, service scaffolding, pinned generation, independent images and [repository verification](tests/repository.md). The [roadmap](docs/roadmap.md) separates these stateless services from planned persistence, identity and delivery. Keep anonymous operations on an isolated development machine.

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
go test -mod=readonly -count=1 ./...
go run ./services/solo/cmd/solo
```

Send the first request above to port 8080. For a worker, Go and the module dependencies suffice. The [product guide](dev/templates/product.md) covers workers, RPC peers and the full generator installation for `just check`.

## Check a service image

Image and smoke commands also use jq and a local Docker daemon with Buildx and Compose.

```sh
mise install --locked jq
export PATH="$(mise bin-paths jq | paste -sd: -):$PATH"
just list-targets --json
just build solo
just smoke solo
```

The [smoke check](deploy/README.md) builds a non-root image, exercises real requests on a private loopback network and verifies termination. From this template checkout use `just smoke standalone` or `just smoke quotes`. See [PR verification profiles](.github/workflows/README.md) and [offline candidates](docs/operations/release.md). No registry credentials or production deployment are included.

## Product direction

A team starts a product, selects the infrastructure it needs and writes its first business operation. Adding a durable event should bring the database migration, publisher, recovery procedure, telemetry and failure tests with it. An HTTP-only service should start without a database, broker, cache or monitoring stack.

There are two outputs at different stages.

| Output | What the developer gets |
| --- | --- |
| **Clean product** | A chosen module path, local profiles, service scaffolding, generators, checks, images and source metadata. No sample shop or credentials. Durable integrations are planned. |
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

Add owned PostgreSQL roles, migrations and optional cache behavior before introducing transactional publication and redelivery.
