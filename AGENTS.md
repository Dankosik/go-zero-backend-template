# Working on the template

## Product principles

**Start with a real user action and the Go code the next agent should write.** Make tested components easy to find, copy and verify in monoliths and microservices.

Use the smallest test or example that exposes the failure. When callers repeat a technical decision, share the mechanism if one fix should cover them all. Keep business rules explicit.

Prefer self-hostable open source, native APIs and go-zero where useful. Use standard contract generators. No custom project generator, central SDK or template updater.

Challenge requirements against the [product vision](docs/vision.md). Remove obsolete paths completely. Protect product data and obligations. The template has no compatibility requirement.

Before claiming readiness, explain what the next service reuses, what it must still implement and why.

## Engineering skills

Before writing or editing Go, all agents and subagents must read and apply `production-go:go-coder` and its applicable references and skills.

## Repository rules

* Keep only lasting rules here. Write project materials in English. Distinguish results from plans in the user’s language.
* Keep `main` read-only during development. Isolate each writer. Follow the [branch workflow](docs/development/contributing.md#branches-and-parallel-agents). Publish and merge only when authorized.
* Follow the [implementation and verification rules](docs/development/contributing.md#implementation-and-verification) for module changes.
