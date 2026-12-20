# ADR 004 — Contract sources and compatibility

**Status — accepted direction, 16 December 2026.** Service owners approve wire changes with affected readers. Template maintainers own reproducible tooling.

## Decision

For the disposable Messaging fixture, use the [Orders equality and response rules](../architecture/messaging/draft.md#http-outcomes-for-orders) and [binary event profile](../architecture/messaging/contracts.md). Preserve raw occurrence time, original Protobuf bytes and the original destination on resend. Reject ambiguous attributes and compare the retained identity independently of attempt traces. Keep the existing Notes conflict contract.

**Schema verification, 20 December 2026.** Require the same STANDARD lint without comment exemptions in development and in the committed-tree check. Keep an independent FILE policy for the ancestor comparison so edits to the checkout configuration cannot waive compatibility. Validate Git success before interpreting an empty status after each render. Revert the local settings and generation checks together while retaining the independent policy.

Use go-zero API definitions for HTTP. Generate Swagger 2, convert it to OpenAPI 3.0.3 and add only semantics missing from the source language. Use Protobuf for RPC and typed, versioned binary events. Buf owns shared wire generation and compatibility checks. Use goctl for service scaffolding. Keep generated and editable paths separate.

The producer owns `api/events/NAME/events/vN` and the generated bindings in `internal/gen/events/NAME/vN`. Keep events and RPC in separate Buf modules. Each uses STANDARD lint and FILE compatibility against its own committed history, including when the other module has no contracts.

Generation and [command inventory](009-repository.md) infer service owners from the same source tree. Require every owner's profile before rendering. Keep discovery independent of compiled packages and the Git index so a product can rebuild missing bindings. Reserve each RPC owner's `internal/gen/NAMEv1` and each event producer's `internal/gen/events/NAME` Go files for wire output. An unexpected Go file there stops publication for manual review. Preserve editable files in mixed directories and follow [generation recovery](../../dev/README.md#publication-and-recovery).

Verify actual mounted behavior and old consumers independently of generated diffs. The [contract register](../technology.md#contracts-and-trust) records tools, security boundaries and evidence. A login token alone does not grant API access. Each service authorizes its own action, including replay.

Use [CloudEvents attributes and the template NATS mapping](../../api/events/README.md) with UUIDv7 identities and immutable Protobuf payloads. Treat this as a versioned interoperability contract. Use jwt/v5 and keyfunc for API access, with separate go-oidc login support if a browser client needs it. Require verified mutual TLS between deployed services. Retain the current loopback-only foundation until the trust profile is implemented and tested.

## Alternatives and consequences

A Go-first OpenAPI router duplicates ADR 001's HTTP ownership. Hand-maintained parallel schemas drift. JSON events improve manual inspection but introduce another schema evolution path. Contract fixtures must cover information lost during conversion and the behavior of retained event bytes.

Retire conversion once native generation preserves the tested surface. Revisit event encoding with an identified external consumer and a migration horizon. Preserve existing readers until outstanding payloads drain.
