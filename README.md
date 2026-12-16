# Go Zero Backend Template

Build production-ready Go microservices with go-zero, proven distributed systems patterns, and a complete development infrastructure. Focus on business logic from day one.

**Status — architecture and repository blueprint.** This checkout contains the design, a [Go module declaration](go.mod) and an [MIT license](LICENSE). There are no runnable services, installed framework dependencies, generators, Docker images or active CI workflows yet. Commands in the design describe the intended developer experience. Track implementation in the [roadmap](docs/roadmap.md).

## What the template should do

A team starts a product, selects the infrastructure it needs and writes its first business operation. Adding a durable event should bring the database migration, publisher, recovery procedure, telemetry and failure tests with it. An HTTP-only service should start without a database, broker, cache or monitoring stack.

The template has two outputs.

| Output | What the developer gets |
| --- | --- |
| **Clean product repository** | A chosen Go module path, service scaffolding, selected integrations, Docker builds, checks, upgrade metadata and product-specific configuration. No sample shop, fake buyer or demo credentials. |
| **Reference system** | An executable shop illustrating cross-service workflows, failure recovery and compatible upgrades. It doubles as a regression suite for the template. |

## Start with a decision

| I want to… | Read |
| --- | --- |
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

## First milestone

Generate one small service using goctl, build its own image and exercise it in a clean repository. Then prove the same workflow with a transactional producer and a consumer that survives redelivery. A developer should be able to remove the examples and still keep the tooling that made them work.
