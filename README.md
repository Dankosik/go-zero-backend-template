![nilshift](docs/assets/nilshift.svg)

[![Go version](https://img.shields.io/github/go-mod/go-version/Dankosik/nilshift?label=&logo=go&logoColor=white&labelColor=344257&color=087dbb)](go.mod) [![Pull request checks](https://img.shields.io/github/actions/workflow/status/Dankosik/nilshift/ci.yml?event=pull_request&logo=github&label=PR%20checks&labelColor=344257)](https://github.com/Dankosik/nilshift/actions/workflows/ci.yml?query=event%3Apull_request) [![Integration on main](https://img.shields.io/github/actions/workflow/status/Dankosik/nilshift/integration.yml?branch=main&logo=githubactions&logoColor=white&label=integration&labelColor=344257)](https://github.com/Dankosik/nilshift/actions/workflows/integration.yml?query=branch%3Amain) [![License](https://img.shields.io/github/license/Dankosik/nilshift?label=license&labelColor=344257&color=087f71)](LICENSE)

# Your first commit should be a feature

nilshift is a Go backend framework for developers and coding agents. Copy the platform into your product once, then use ordinary Go imports to choose what each service needs. You own the source and can change any layer.

[Create a repository](https://github.com/Dankosik/nilshift/generate) · [Build a service](docs/building-a-service.md) · [Explore the architecture](docs/architecture/README.md) · [Read the vision](docs/vision.md)

## Start with a feature

Suppose a team admin can invite a colleague. You decide who can send an invitation, when it expires, and what a retry should return. nilshift provides the HTTP boundary, identity checks, PostgreSQL transactions, and durable jobs. You can save the invitation and queue the email in the same transaction, without running a message broker.

Start with [one shared copy of the platform](docs/decisions/003-distribution.md) under your own Go module path. Give your coding agent the [assembly guide](docs/building-a-service.md) and a brief that describes the first user action, permissions, and expected behavior if the response is lost.

| What you need | What to use |
| --- | --- |
| A stateless API | OpenAPI, standard Go HTTP handlers, health checks, and telemetry |
| A service with durable writes | PostgreSQL, explicit migrations, and idempotency receipts or domain keys |
| Work that must survive a restart | Transactional jobs in the same database as the business change |
| Independent services | Authenticated gRPC calls or [durable events](docs/architecture/messaging.md) with an outbox and inbox |

## How the framework fits together

Start with the **assembly layer** for common workflows. It connects the standard components and handles recurring work such as startup, readiness, and shutdown. When an endpoint needs different behavior, use the **individual components** directly. Both paths keep your handlers, contexts, transactions, and clients familiar to Go developers.

The source lives in `internal/platform`. The services in `examples` and the suites in `tests` verify how the components work together. Use `build` and `deploy` for container builds, provisioning, diagnostics, and observability.

## Verify the checkout

With the repository toolchain installed, run `just check` for the Docker-free checks. Run `just test-integration` with Docker available to exercise the backend against disposable dependencies.

## Further reading

* [Technology choices](docs/technology.md) · [Architecture decisions](docs/decisions/README.md) · [Distributed systems patterns](docs/patterns/README.md)
* [Operations and recovery](docs/operations/README.md) · [Security and deployment](SECURITY.md)
* [Contributing to nilshift](docs/development/contributing.md) · [MIT license](LICENSE)
