# S01 — Run a backend from selected source

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** An agent can take one real HTTP operation into an independent Go module, change the business rule and run it without this checkout.

## Current checks

Follow the [independent HTTP example](../../development/README.md#use-a-pattern-in-a-product). Start from the [Standalone control](../../../README.md#first-request) and its [operation test](../../../services/standalone/internal/handler/operation_test.go). Use a disposable directory outside the starter. Preserve the license and keep test identities and repository policy out of the copy.

[Original task and baseline](https://github.com/Dankosik/go-zero-backend-template/blob/3beb9adac128105c42d15b5507f4b24c1a3def1a/docs/roadmap/simplification/01-source-adoption.md)

## Acceptance

- With the starter inaccessible, workspace discovery disabled and no local replacement pointing to it, run `go test -count=1 ./...`, `go build ./...` and the API from the independent module. Allow normal module downloads. Verify the running process answers the request, rejects an invalid input and stops cleanly.
- No generator-specific command, profile, export manifest, starter Git history, broker, store or operator credential is needed. A second checkout of that product can use its own files.
- Modify the operation deliberately in the disposable copy. The original assertion catches the wrong result. Restore it and show the control passing. The original checkout stays unchanged.
