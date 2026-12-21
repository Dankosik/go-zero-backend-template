# Contract ownership

[Architecture](../docs/architecture/README.md) · [Generation](../dev/README.md)

| Surface | Authoritative input | Review owner |
| --- | --- | --- |
| [HTTP](http/README.md) | Service-specific go-zero API specification and documented semantics | Public endpoint owner |
| [RPC](proto/README.md) | Protobuf schema | RPC provider with affected client owners |
| [Events](events/README.md) | Versioned event schema, subject and delivery contract | Producer with all affected subscribers |

Keep one editable source per wire contract. Pin the toolchain and generate bindings deterministically. Keep compatibility checks independent of snapshot generation. An unchanged schema can still break behavior through a new status code, deadline or event meaning. [Adding pagination to a list](../docs/patterns/research/cursor-pagination.md#the-continuation-contract) can leave existing callers with only the first page.

Before a breaking change, identify all readers, queued messages and rollback versions. Add the compatible path first. Upgrade consumers, switch writers and retire the previous form only after the supported replay horizon.

## Regenerate a binding

Use the [pinned tools](../dev/README.md) at the repository root. Run `just tools` to install all three Go generators or `just tools --api` for goctl alone. Run `just generate` for all contracts, or select a surface.

| Command | Source | Outputs |
| --- | --- | --- |
| `just generate http` | [Standalone](http/standalone.api), [Quotes](http/quotes.api) and the [Invitations example](../tests/adoption/invitations.api) | goctl writes `internal/handler/routes.go` and `internal/types/types.go` under each destination. |
| `just generate rpc` | [Rates](proto/rates/v1/rates.proto) and the [Catalog fixture](../tests/adoption/testdata/messaging/api/proto/catalog/v1/catalog.proto) | goctl and protoc produce Rates server dispatch. [Buf](../buf.gen.yaml) writes Go messages and gRPC bindings in each tree's `internal/gen`. |
| `just generate events` | [OrderDrafted](../tests/adoption/testdata/messaging/api/events/orders/events/v1/order_drafted.proto) | [Buf](../buf.events.yaml) runs only protoc-gen-go and writes the producer's versioned event binding inside the fixture. |

The [binding script](../dev/bindings.py) checks the selected tools before rendering. It gives goctl copies of the contracts, a temporary Go workspace and a private home directory. Only the files above reach the checkout. The default goctl stubs can return an empty success, so supply each new handler and logic method in application code. A missing implementation then fails the build. Keep strict decoding, error handling, entry points, configuration, tests and migrations under normal review.

Use `just verify-tools` for the complete tool set. Run `just schema` for Protobuf lint and `just check` to detect missing or stale outputs and exercise the code. Review the diff and commit contract and binding changes together. If generation is interrupted, inspect the diff, preserve application edits and rerun generation. Review obsolete wire files explicitly. The script never cleans the shared output tree.
