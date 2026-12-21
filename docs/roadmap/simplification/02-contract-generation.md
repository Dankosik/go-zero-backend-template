# S02 — Regenerate contracts with standard tools

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** Reproduce the HTTP, RPC and event bindings with the pinned goctl, Buf and protoc tools. Preserve normal Go edits and keep application assembly under product control.

**Requires.** No preceding task. Coordinate output locations with [S03](03-command-inventory.md). [S01](01-source-adoption.md) is a convenient second module for checking import paths.

## Work

- Trace `dev/generator/render.go`, `dev/generator/tools.go`, `dev/tools.sh`, `dev/tools/go.mod`, `dev/templates/goctl/` and both Buf templates. Identify the source and owner of each derived file. Account for the event generation in `tests/adoption/messaging.go` even though the runnable example lives under test data.
- Exercise the pinned tools against Standalone, Quotes, Rates and a typed event. Prefer standard configuration and documented invocations. Separate one-time goctl scaffolding from reproducible routes, types, server dispatch and bindings. Resolve duplicate entry points, overwritten handlers or competing writers of the same Protobuf output at the source. Never hand-edit generated files.
- Keep tool selection and version validation usable independently of the generator executable. Follow the actual consumers in `justfile`, `dev/security.py`, `dev/pr_gate.py` and the workflows. Retain the distinct full tool verification used for repository checks. Move surviving responsibilities with their callers.

**Decision.** Decide whether any custom goctl override protects a real contract the pinned default cannot supply. Prefer normal editable code for application behavior. A narrow, justified rendering step may isolate generated outputs. It must not infer services, edit product logic or recreate the exporter.

**Starting check.** Compare `just generate` and `just check` with the native commands on disposable copies. The baseline `TestGeneratorToolRequirements` is in the foundation-tagged `./tests/adoption` package. Check outputs, required tools and failures in addition to command status.

## Acceptance

1. Start clean. Regenerate twice and compare the tree. Change one contract, regenerate and show that the matching derived files change. Restore a missing binding. An unrelated contract, edited handler, operation test and migration remain intact. Generating RPC must not clean the event outputs.
2. Build and exercise [the HTTP and RPC examples](../../../api/foundation.md) and check a retained event against its reader. An unfinished method cannot report successful execution. A deliberately stale binding fails the relevant check.
3. Retain P0.5. A plain worker needs no generators. HTTP-only regeneration needs no RPC plugins. Event-only generation works without a gRPC plugin. A missing required RPC tool fails before any partial update. Use the current `TestGeneratorToolRequirements` cases as inputs to the replacement tests.

**Handoff.** Give [S04](04-http-and-rpc.md), [S05](05-data-and-cache.md) and [S07](07-event-delivery.md) the supported generation commands. [S10](10-remove-generator.md) needs an explicit list of any tool or template input still in use, including its non-generator owner.
