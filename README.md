# Go Zero Backend Template

Reusable Go implementations of common backend problems, designed for an AI agent to take into an independent product. Start with a real user action, choose the necessary components and write the product’s business logic. A monolith and a set of microservices can use the same technical patterns.

**Start here** · [Product vision](docs/vision.md) · [Capability catalog](internal/platform/README.md) · [Pattern examples](docs/patterns/README.md) · [Roadmap](docs/roadmap.md)

## Product direction

An agent should be able to copy the relevant source, configuration, SQL and tests, then connect them with ordinary Go. The product owns its copy. Prefer go-zero where it helps and use native library APIs directly. Keep common technical policy in shared packages inside the product.

For example, sending a confirmation after a database write can use one PostgreSQL transaction and a River job. If another service must react independently, add [Outbox](internal/platform/outbox/README.md), JetStream and [Inbox](internal/platform/inbox/README.md). A simple HTTP service needs none of those dependencies.

The backend deliverable includes the server code, client contract, buildable images and application-specific settings. Frontend development and infrastructure deployment are separate responsibilities. See [source ownership](docs/decisions/003-distribution.md) and [handoff](docs/decisions/007-release.md).

## What works today

Try local REST, the Quotes → Rates RPC pair, [browser sign-in and Bearer authentication](internal/platform/identity/README.md), [data checks](tests/data.md) with PostgreSQL and optional Valkey, or the [Messaging rehearsals](tests/messaging.md) with River and JetStream. Keep anonymous operations on an isolated development machine. See [current capabilities and gaps](docs/roadmap.md#current-state) before relying on an integration.

For HTTPS, verified PostgreSQL connections and optional mutual TLS, see the [protected runtime exercise](tests/foundation.md#protected-runtime) and [operator inputs](docs/operations/README.md#protected-service-runtime). Its test credentials stay in disposable fixtures.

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

Quotes uses a generated client on one zrpc connection to Rates at `127.0.0.1:8081`. If you change the [Rates listener](services/rates/etc/rates.yaml), update `Peers.Rates.Target` in [quotes.yaml](services/quotes/etc/quotes.yaml) and restart Quotes. No registry, container or collector is required.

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

Follow the [source adoption guide](docs/development/README.md#use-a-pattern-in-a-product). Start with a caller below. Take the relevant source, configuration, SQL and tests into your module. Keep synthetic identities and fault controls in tests.

| I need to… | Reusable component | See it in use | Verify |
| --- | --- | --- | --- |
| Confirm a browser action at `POST /v1/confirm` | [Identity](internal/platform/identity/README.md) | [Browser sign-in](tests/adoption/testdata/invitations/README.md) | [Authentication tests](tests/authentication/) |
| Create and read an invitation at `/v1/invitations` | [Copy the protected operation](docs/development/README.md#take-the-protected-operation) | [HTTPS command](tests/adoption/invitations/testdata/cmd/api/main.go), [handler](tests/adoption/invitations/internal/handler/invitations.go), [writer](tests/adoption/invitations/internal/svc/postgres.go) and [reader](tests/adoption/invitations/internal/svc/invitation.go) | [Independent build, restart and recovery](tests/data.md#durable-invitations) |
| Check current access on a retry | [Bearer authorization](tests/adoption/invitations/internal/svc/bearer.go) and [replay](tests/adoption/invitations/internal/svc/replay.go) | [Invitations](tests/adoption/invitations/internal/handler/authorization_test.go) and [Booking](tests/adoption/testdata/booking/internal/handler/reservations.go) | [Authorization and revocation](tests/authorization.md) |
| Store a change safely | [PostgreSQL](internal/platform/postgres/README.md) | [Notes edit](tests/adoption/testdata/notes/services/notes/cmd/notes/rename.go) | [Concurrent edits and lost replies](tests/data.md#atomic-edits) |
| Replay a saved result | [Request idempotency](internal/platform/idempotency/README.md) | [Receipt lookup and write](tests/e2e/receipt_test.go) | [Replay after restart](tests/e2e/README.md) |
| Run a local job after a restart | [River jobs](internal/platform/jobs/README.md#enqueue-and-execute) | [Prepare an invitation](tests/adoption/invitations/testdata/jobs/README.md) or [schedule expiry](tests/adoption/testdata/messaging/services/orders/internal/expiry/schedule.go) | [Recovery without a broker](tests/adoption/testdata/messaging/services/orders/internal/expiryworker/README.md) |
| Notify another service after commit | [Outbox](internal/platform/outbox/README.md#service-author-experience) and [Inbox](internal/platform/inbox/README.md) | [TestPublicationDecisions](tests/e2e/publication_test.go), [Invitations event](tests/adoption/invitations/testdata/events/README.md) and [Audit consumer](tests/adoption/testdata/messaging/services/audit/internal/consumer/audit.go) | [Delivery and redelivery](tests/e2e/README.md) |
| Speed up display reads | [Redis client](internal/platform/redis/README.md) | [Notes cache-aside](tests/adoption/testdata/notes/services/notes/cmd/notes/display.go) | [Stale reads and fallback](tests/data.md#optional-display) |

## Change a contract

The [tool guide](dev/README.md) lists the pinned executables and which files each command writes. With Go, Just, Python, Buf and protoc on PATH, run the following in a trusted checkout.

```sh
just tools
just generate
just check
```

Try changing a request in [standalone.api](api/http/standalone.api). Regenerate with `just generate http`, inspect the changed bindings, and adapt the handler, logic and [operation test](services/standalone/internal/handler/operation_test.go) together. Tests and business code belong to the service.

## Check a service image

Install the [image prerequisites](docs/development/README.md#set-up-the-tools) and start a local Docker daemon.

```sh
just list-targets --json
just build standalone
just smoke standalone
just smoke quotes
```

The [smoke check](deploy/README.md) builds a non-root image, exercises real requests on a private network and verifies termination. Quotes runs with Rates. Standalone needs no peer or store. The [data checks](tests/data.md) exercise database roles and optional cache behavior on disposable infrastructure. See [PR checks](.github/workflows/README.md) and [backend handoff](docs/operations/release.md) for what remains before deployment.

## Find the right guide

| Question | Read |
| --- | --- |
| Who owns the behavior? | [Architecture](docs/architecture/README.md) · [Decisions](docs/decisions/README.md) · [Technology choices](docs/technology.md) |
| What does failure look like? | [Focused examples](services/README.md) · [Verification plan](tests/README.md) · [Recovery](docs/operations/README.md) |
| How are bindings and commands built? | [Contracts](api/README.md) · [Tools](dev/README.md) · [Developer workflow](docs/development/README.md) |
| What can we verify before handoff? | [Images](build/README.md) · [Isolated tests](deploy/README.md) · [CI](.github/workflows/README.md) · [Security](SECURITY.md) |
| How should an agent work here? | [Project principles](AGENTS.md) · [Contributing](docs/development/contributing.md) · [Changelog](CHANGELOG.md) |
