# Working on the template

## Product principles

**Start with a real user action and the Go code the next agent should write.** Keep components easy to find, reuse and verify.

* Treat `internal/platform` as a modular Go library: each product [owns the full library or selected packages](docs/decisions/003-distribution.md), shares it across services and avoids template SDK or release coupling.
* Check existing code, Go stdlib, go-zero and installed dependencies first. Replace custom infrastructure with mature libraries when cheaper to maintain (even adding a dependency); verify failure behavior on the chosen version.
* Build custom infrastructure only for a concrete gap; share fixes needed across callers while keeping business rules and distinct failure policies explicit.
* Prefer self-hostable open source, native APIs and standard contract generators—no custom project generator or template updater.
* Challenge requirements against the [product vision](docs/vision.md). Delete obsolete paths completely; protect product data and obligations. The template has no compatibility requirement.
* Use the smallest test or example exposing the failure; before claiming readiness, state what the next service reuses, still implements and why.

## Engineering skills

Before writing or editing Go or Go tests, all agents and subagents must read and apply `production-go:go-coder`, `production-go:go-testing`, and their applicable references and skills.

## Repository rules

* Keep only lasting rules here. Write project materials in English; distinguish results from plans in the user’s language.
* Keep `main` read-only during development. Isolate each writer, follow the [branch workflow](docs/development/contributing.md#branches-and-parallel-agents) and publish or merge only when authorized.
* Follow [implementation and verification rules](docs/development/contributing.md#implementation-and-verification) for module changes and [test design and placement rules](tests/README.md#test-design-and-placement) before adding or editing tests.
