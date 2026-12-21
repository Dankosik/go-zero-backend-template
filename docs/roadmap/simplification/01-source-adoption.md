# S01 — Run a backend from selected source

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** An agent can take one real HTTP operation into an independent Go module, change the business rule and run it without this checkout. Establish the simplest working path before removing the exporter.

**Requires.** No other task. Use the existing [Standalone request](../../../README.md#first-request) as the control. This proof can proceed alongside tooling and fixture work.

## Work

1. Trace the server entry point, configuration, handler, application logic and imports under `services/standalone`. Identify the Go source, bindings, settings, module dependencies and tests the operation actually needs. Keep applicable license notices. Leave sample identities, private settings and repository policy behind.
2. In a disposable directory outside the starter, create a Go module with a different import path. Bring in the selected source and adapt the imports. Use ordinary Go assembly. For the first run, committed bindings are sufficient. [S02](02-contract-generation.md) owns repeatable generation from the contract.
3. Exercise the service with its own local settings and a changed rule. Keep the example isolated from real traffic. Show an agent how to repeat this in [the adoption guide](../../development/README.md#use-a-pattern-in-a-product). Prefer a short worked example or an existing test over a new copy command or dependency resolver.

**Decision.** If the imports pull in platform code unrelated to the operation, distinguish actual runtime requirements from transitive module entries. Split a dependency only when it forces unwanted setup or prevents the independent build. Keep the base example free of infrastructure that the operation never calls.

**Starting check.** Use `go test -count=1 ./services/standalone/internal/handler` and the mounted `POST /v1/double` request as the starting pair. With input 5, expect HTTP 200 and result 10 before changing the rule.

## Acceptance

- With the starter inaccessible, workspace discovery disabled and no local replacement pointing to it, run `go test -count=1 ./...`, `go build ./...` and the API from the independent module. Allow normal module downloads. Verify the running process answers the request, rejects an invalid input and stops cleanly.
- No generator-specific command, profile, export manifest, starter Git history, broker, store or operator credential is needed. A second checkout of that product can use its own files.
- Modify the operation deliberately in the disposable copy. The original assertion catches the wrong result. Restore it and show the control passing. The original checkout stays unchanged.

**Handoff.** Give [S04](04-http-and-rpc.md) the working HTTP control and [S10](10-remove-generator.md) the steps to repeat after deletion. If adoption still depends on a starter file, identify the exact consumer and keep its removal open.
