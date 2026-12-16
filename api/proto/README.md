# RPC contract

[Contract map](../README.md) · [Shared bindings](../../internal/gen/README.md)

Use Protobuf as the source for go-zero zrpc services. Pin message and service generators. Use Buf for schema lint and compatibility. Assign each generated file to one tool and avoid producing a second copy of shared types.

Keep published package names, method paths, field numbers and presence semantics stable. Reserve removed numbers and names. Bound messages, propagate deadlines and require verified peer identity outside local experiments. An adapter must verify that a reply matches the requested product and that zero differs from missing data.

Run old-client/new-server and new-client/old-server scenarios across the supported range. Include cancellation, oversized input and an unavailable peer.
