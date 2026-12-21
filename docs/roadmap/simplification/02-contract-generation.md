# S02 — Regenerate contracts with standard tools

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** Reproduce the HTTP, RPC and event bindings with the pinned goctl, Buf and protoc tools. Preserve normal Go edits and keep application assembly under product control.

## Current checks

[Generation and file ownership](../../../dev/README.md#mapping-goctl-to-this-repository) identify the exact tools and outputs. Exercise [binding controls](../../../tests/compatibility/test_bindings.py), the [process suite](../../../tests/contract/foundation_test.go) and [event readers](../../../tests/compatibility/events).

[Original task and baseline](https://github.com/Dankosik/go-zero-backend-template/blob/3beb9adac128105c42d15b5507f4b24c1a3def1a/docs/roadmap/simplification/02-contract-generation.md)

## Acceptance

1. Start clean. Regenerate twice and compare the tree. Change one contract, regenerate and show that the matching derived files change. Restore a missing binding. An unrelated contract, edited handler, operation test and migration remain intact. Generating RPC must not clean the event outputs.
2. Build and exercise [the HTTP and RPC examples](../../../api/foundation.md) and check a retained event against its reader. An unfinished method cannot report successful execution. A deliberately stale binding fails the relevant check.
3. Retain P0.5. A plain worker needs no generators. HTTP-only regeneration needs no RPC plugins. Event-only generation works without a gRPC plugin. A missing required RPC tool fails before any partial update.
