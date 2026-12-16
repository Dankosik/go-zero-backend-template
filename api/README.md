# Contract ownership

[Architecture](../docs/architecture/README.md) · [Generation](../dev/README.md)

| Surface | Authoritative input | Review owner |
| --- | --- | --- |
| [HTTP](http/README.md) | Service-specific go-zero API specification and documented semantics | Public endpoint owner |
| [RPC](proto/README.md) | Protobuf schema | RPC provider with affected client owners |
| [Events](events/README.md) | Versioned event schema, subject and delivery contract | Producer with all affected subscribers |

Keep one editable source per wire contract. Pin the toolchain and generate bindings deterministically. Keep compatibility checks independent of snapshot generation. An unchanged schema can still break behavior through a new status code, deadline or event meaning. [Adding pagination to a list](../docs/patterns/research/cursor-pagination.md#the-continuation-contract) can leave existing callers with only the first page.

Before a breaking change, identify all readers, queued messages and rollback versions. Add the compatible path first. Upgrade consumers, switch writers and retire the previous form only after the supported replay horizon.
