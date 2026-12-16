# Go Zero Backend Template

Build and run independent go-zero services in one Go module. Start with a local HTTP operation, call a typed RPC peer or create a product without reference services.

**Working today** — local REST, unary zrpc, service scaffolding, pinned generation and offline business logic. The [roadmap](docs/roadmap.md) separates this foundation from planned persistence, identity, images, CI and deployment. Use only on an isolated development machine.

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

GitHub's **Use this template** copies the entire reference checkout, including the example services. For a clean product, clone this repository as shown above and use `just new-project`. Install mise, review `mise.toml` and choose a new destination outside this repository.

```sh
mise trust
mise install
mise exec -- just tools
mise exec -- just verify-tools
mise exec -- just new-project example.org/measure ../measure
cd ../measure
mise trust
mise install
mise exec -- just tools
mise exec -- just add-service maths rpc
mise exec -- just add-service calc api --rpc-client=maths
mise exec -- just foundation
```

The new project includes its own guide, build inputs, tests and provenance. Run `just run maths` and `just run calc` in separate terminals with mise active. The starter API takes the same double request on port 8080.

## Product direction

A team starts a product, selects the infrastructure it needs and writes its first business operation. Adding a durable event should bring the database migration, publisher, recovery procedure, telemetry and failure tests with it. An HTTP-only service should start without a database, broker, cache or monitoring stack.

There are two outputs at different stages.

| Output | What the developer gets |
| --- | --- |
| **Clean product** | A chosen module path, local profiles, service scaffolding, generators, checks and source metadata. No sample shop or credentials. Infrastructure integrations and image builds are planned. |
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

Build a non-root image from an independent generated command and run the same checks from a clean checkout in CI. Then prove the transactional producer and consumer path against real infrastructure.
