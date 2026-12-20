# P0.5 Check a product with the tools it needs

[Delivery roadmap](../../roadmap.md#p0-repair-the-first-development-loop) · [Setup](../../development/README.md#set-up-the-tools) · [Tool ownership](../../decisions/003-distribution.md)

**Goal.** After HTTP-only setup, a developer can run `just check` without installing the RPC toolchain. Adding a contract that needs another tool must still fail early if that tool is unavailable or incompatible.

**Prerequisites.** Independent of the other P0 tasks. A defines which tools each command checks. B needs that behavior to exercise the exported recipes. Use the repository’s pinned Go and Just, Git, Bash, standard utilities and access to module dependencies.

## A. Align setup, generator checks and the Just entry point

Choose an unused absolute `DEST` outside a committed starter. Isolate PATH, HOME, mise discovery and the product’s `.tools/bin` from global and starter installations. Confirm that Buf, protoc and both Protobuf plugins are absent for this case.

```sh
go run ./dev/generator new-project example.org/toolcheck "$DEST"
cd "$DEST"
just tools --api
just add-service solo api
PATH="$PWD/.tools/bin:$PATH" go run ./dev/generator check
just check
```

At the roadmap revision the generator checks the selected profiles successfully. In the [Just recipes](../../../justfile), `check` reaches `static-inputs` through `static`. The unconditional `verify-tools` prerequisite asks for the full generator set.

- Reuse the [generator’s owner and event discovery](../../../dev/generator/main.go) and [tool requirements](../../../dev/generator/tools.go). Keep installation and verification consistent with [the pinned installer](../../../dev/tools.sh). Avoid a second tool matrix in shell or Just.
- Preserve the Just version check, required tool identity checks, schema lint when applicable, both module checks, generation drift detection, formatting, vet, tests and build. Routine verification must not silently install missing tools.
- **Decision to settle.** The [full CI path](../../../dev/ci.sh) also calls `static-inputs`. Decide where full verification remains explicit before narrowing that shared recipe. Preserve `just verify-tools` as the complete generator check and retain release and audit tool verification in their existing scopes.

**Accept.** The HTTP-only sequence passes with only goctl installed by `just tools --api`. An explicit full verification in that same environment reports a missing dependency. Removing goctl fails the selected check. A wrong pinned version or stale generated output still fails.

## B. Verify the selected tools in independent exports

Extend [TestGeneratorToolRequirements](../../../tests/adoption/adoption_test.go) beyond direct generator calls to the actual product recipes. Use [the existing tool tests](../../../dev/generator/tools_test.go) for version and identity failures. Check command-specific needs independently from the union for the whole project.

| Setup | Observable outcome |
| --- | --- |
| Plain timer worker | Generate and check without goctl, Buf, protoc or either plugin. The Just path retains its ordinary host prerequisites. |
| HTTP-only Solo | The short setup works through `just check`. The same sources generated with a complete installation are identical. |
| Worker with event schemas and no RPC | Buf and protoc-gen-go are required. No gRPC plugin, protoc executable or goctl is needed for this worker. |
| API added against an existing RPC peer | Adding the client uses goctl and Buf. A subsequent whole-project check includes the RPC owner’s full requirements. |
| RPC service or mixed product | Remove a required RPC tool in turn. Addition or regeneration names the missing tool and leaves source, profiles and generated files intact. Restore the tools and repeat successfully. |

**Exit.** Run the short path in a fresh product without inherited binaries. Run the full generator checks in the complete setup and confirm the normal CI caller still verifies its intended scope. Update [the starter quick start](../../../README.md#create-a-product), [generation guide](../../../dev/README.md#mapping-goctl-to-this-repository) and [exported instructions](../../../dev/templates/product.md#verify-the-product) so developers can tell when to extend setup. Keep tool upgrades and unrelated CI redesign out of this change.
