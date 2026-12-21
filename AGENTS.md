# Working on the template

## Product principles

**Give an AI agent tested backend implementations it can take into an independent product.** The agent writes product-specific business logic and connects the selected components. Support both monoliths and microservices.

Design for reliable operation in a typical commercial application. Prefer self-hostable open source, native APIs and go-zero where it helps. Share recurring technical work in internal Go packages. Use standard contract generators. Do not build a custom project generator, central SDK or template updater.

Prove each pattern with an integration test or the smallest working example that exposes its failure modes. The template has no backward compatibility requirement. Remove superseded mechanisms completely. Protect actual product data and obligations.

Read the [product vision](docs/vision.md) for scope and architecture decisions. Explain the outcome and remaining gaps in the user’s language. Distinguish current behavior from plans.

## Engineering skills

Before writing or modifying Go code, every agent, including each subagent, must read and apply `production-go:go-coder`. Follow its guidance on which related skills and references to use for the change.

## Repository rules

* Keep only lasting, repository-wide guidance here. Write project materials in English. Put priorities in the [roadmap](docs/roadmap.md).
* Keep primary `main` read-only for development. Use an isolated checkout per writer. Follow the [branch workflow](docs/development/contributing.md#branches-and-parallel-agents) for parallel work and integration. Publish and merge only when authorized.
* Follow the [implementation and verification rules](docs/development/contributing.md#implementation-and-verification) when changing a module.
