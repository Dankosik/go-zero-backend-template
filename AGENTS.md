# Working on the template

## Product principles

**Start with a real user action and the Go code the next agent should write.** Make components easy to find, reuse and verify.

Treat `internal/platform` as a modular Go library. Each product [owns the whole library or selected packages](docs/decisions/003-distribution.md). Share that copy across services. Keep the product independent of any template SDK or release.

Check existing code, the Go standard library, go-zero and installed dependencies first. Replace custom infrastructure with mature libraries when they meet callers’ needs and lower maintenance costs, even if that adds a dependency. Verify failure behavior on the chosen version.

Build custom infrastructure only for a concrete gap. When callers need the same fix, share the mechanism in an existing or new package. Keep business rules and distinct failure policies explicit.

Prefer self-hostable open source and native APIs. Use standard contract generators. No custom project generator or template updater.

Challenge requirements against the [product vision](docs/vision.md). Remove obsolete paths completely. Protect product data and obligations. The template has no compatibility requirement.

Use the smallest test or example that exposes the failure. Before claiming readiness, explain what the next service reuses, what it must still implement and why.

## Engineering skills

Before writing or editing Go, all agents and subagents must read and apply `production-go:go-coder` and its applicable references and skills.

## Repository rules

* Keep only lasting rules here. Write project materials in English. Distinguish results from plans in the user’s language.
* Keep `main` read-only during development. Isolate each writer. Follow the [branch workflow](docs/development/contributing.md#branches-and-parallel-agents). Publish and merge only when authorized.
* Follow the [implementation and verification rules](docs/development/contributing.md#implementation-and-verification) for module changes.
