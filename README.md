# Go Zero Backend Template

Start with a working Go operation. Copy the full [platform library](internal/platform/README.md) or selected packages; your product owns the source and keeps tested retry, timeout and shutdown handling across services or a monolith.

[Adoption guide](docs/development/README.md) · [Examples](examples/README.md) · [Platform packages](internal/platform/README.md) · [Roadmap](docs/roadmap.md) · [Product vision](docs/vision.md)

## Create a product

Pick a user action: each row links package, caller and test.

| I need to… | Reuse | Follow the caller | Check the result |
| --- | --- | --- | --- |
| Accept a JSON write | [HTTP](internal/platform/web/) | [Standalone](examples/standalone/internal/handler/doublehandler.go) | [Mounted operation](examples/standalone/internal/handler/operation_test.go) |
| Write to PostgreSQL | [Transactions](internal/platform/postgres/) | [Invitations](examples/invitations/internal/svc/postgres.go) | [Transaction boundaries](examples/invitations/integration/postgres_test.go) |
| Verify the caller and authorize a resource | [Bearer](internal/platform/identity/bearer/) | [Membership and access](examples/invitations/internal/svc/bearer.go) | [Revocation](examples/invitations/integration/revocation_test.go) |
| Recover a saved result after a lost reply | [Idempotency](internal/platform/idempotency/) | [Authorized replay](examples/invitations/internal/svc/replay.go) | [Replay and conflict](examples/invitations/integration/authorization_test.go) |
| Reserve limited stock without overselling or double release | [Transactions](internal/platform/postgres/) and [Idempotency](internal/platform/idempotency/) | [Inventory](examples/inventory/) | [Contention and recovery](examples/inventory/integration/reservation_test.go) |
| Settle a reservation after a payment decision | [Outbox](internal/platform/outbox/) and [Inbox](internal/platform/inbox/) | [Payments and Inventory](examples/inventory/README.md#inventory-and-payments-saga) | [Recovery and compensation](examples/inventory/integration/saga_test.go) |
| Queue local work in the write transaction | [River jobs](internal/platform/jobs/) | [Invitations mail](examples/invitations/jobs/) | [Worker recovery](examples/invitations/integration/recovery_test.go) |
| Send transactional email with recovery | [Mail](internal/platform/mail/) | [Invitations](examples/invitations/jobs/) and [Booking](examples/booking/jobs/) | [Booking confirmation mail](examples/booking/integration/mail_test.go) |
| Run a PostgreSQL worker | [Worker lifecycle](internal/platform/jobs/command.go) | [Invitations worker](examples/invitations/jobs/cmd/worker/) | [Independent worker process](tests/adoption/invitations_delivery_test.go) |
| Notify another service after commit | [Outbox](internal/platform/outbox/) and [Inbox](internal/platform/inbox/) | [Producer and Audit](examples/invitations/events/) | [Delivery and redelivery](examples/invitations/integration/relay_runner_test.go) |
| Call another service | [Unary RPC](internal/platform/peer/) | [Quotes and Rates](examples/rpc/) | [Outage and recovery](tests/contract/foundation_test.go) |
| Sign in from a browser | [OIDC sessions](internal/platform/identity/browser/) | [Browser confirmation](examples/browser-confirm/) | [Provider and browser](tests/authentication/keycloak/) |
| Cache a display read | [Redis client](internal/platform/redis/) and [display cache](internal/platform/redis/display/) | [Notes](examples/notes/) | [Optional cache](tests/data.md#optional-display) |

Follow the [copy guide](docs/development/README.md#use-a-pattern-in-a-product) for Standalone or [Invitations](examples/invitations/README.md) (with optional jobs/events). Products own source, dependencies, permissions, SQL history and deployment; keep synthetic identities and fault controls in tests. Mail uses a TLS fixture; see [P2](docs/roadmap.md#p2-deliver-an-email-and-reuse-the-components) for event-driven mail and open live acceptance.

## First request

Requires Go 1.27.5 at repo root (downloads modules on first build; generated code is committed).

```sh
git clone https://github.com/Dankosik/go-zero-backend-template.git
cd go-zero-backend-template
go run ./examples/standalone/cmd/standalone
```

In another terminal (expect `{"result":10}`):

```sh
curl -sS -H 'Content-Type: application/json' --data '{"value":5}' http://127.0.0.1:8082/v1/double
```

Stop with Ctrl-C. Anonymous examples bind loopback only; keep them on an isolated dev machine.

## Call a peer

Run [Quotes with Rates](examples/rpc/README.md), stop Rates and compare paid (`503`) vs free (`200`):

```sh
curl -i -H 'Content-Type: application/json' \
  --data '{"source":"local","tier":"free","amount_cents":0}' \
  http://127.0.0.1:8080/v1/quotes
```

See [wire contract](docs/contracts/foundation.md) and [runtime policy](docs/decisions/foundation.md).

## Change a contract

Edit [standalone.api](examples/standalone/standalone.api), [install tools](docs/development/README.md#set-up-the-tools) and run `just generate http`. Review the diff, adapt handler/logic and run `go test -count=1 ./examples/standalone/...`; [generation](dev/README.md#file-ownership) preserves operation tests.

## Verify the backend

Run `just check` without Docker. With Docker: `just test-integration` and `bash dev/smoke_image.sh` (non-root [images](build/Dockerfile)). See [tests](tests/README.md), [CI](.github/workflows/README.md) and [release handoff](docs/operations/release.md).

[Architecture](docs/architecture/README.md) · [Patterns](docs/patterns/README.md) · [Decisions](docs/decisions/README.md) · [Operations](docs/operations/README.md) · [Security](SECURITY.md) · [Contributing](docs/development/contributing.md) · [Changelog](CHANGELOG.md)
