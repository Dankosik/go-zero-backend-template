# ADR 004 — Contract sources and compatibility

**Status — accepted direction, 16 December 2026.** Service owners approve wire changes with affected readers. Template maintainers own reproducible tooling.

## Decision

For the disposable Messaging fixture, use the [Orders equality and response rules](../architecture/messaging/draft.md#http-outcomes-for-orders) and [binary event profile](../architecture/messaging/contracts.md). Preserve raw occurrence time, original Protobuf bytes and the original destination on resend. Reject ambiguous attributes and compare the retained identity independently of attempt traces. Keep the existing Notes conflict contract.

**Schema verification, 20 December 2026.** Require the same STANDARD lint without comment exemptions in development and in the committed-tree check. Keep an independent FILE policy for the ancestor comparison so edits to the checkout configuration cannot waive compatibility. Validate Git success before interpreting an empty status after each render. Revert the local settings and generation checks together while retaining the independent policy.

Use go-zero API definitions for HTTP. Generate Swagger 2, convert it to OpenAPI 3.0.3 and add only semantics missing from the source language. Use Protobuf for RPC and typed, versioned binary events. Buf owns shared wire generation and compatibility checks. Use goctl for route registration, HTTP types and Rates server dispatch. Keep generated and editable paths separate.

The producer owns `api/events/NAME/events/vN` and the generated bindings in `internal/gen/events/NAME/vN`. Keep events and RPC in separate Buf modules. Each uses STANDARD lint and FILE compatibility against its own committed history, including when the other module has no contracts.

The [binding commands](../../api/README.md#regenerate-a-binding) reproduce explicit contract outputs independently of compiled packages and the Git index. Stage goctl in a private workspace because it can rewrite the specification, update a workspace and emit successful placeholder methods. Discard those scaffolds and the intermediate protoc files. Each service supplies its entry point, handlers, logic and assembly as ordinary Go. The [command inventory](009-repository.md) and compatibility checks validate the corresponding service inputs separately.

Reserve `internal/gen` Go files in the repository, Messaging and [Invitations publication](../../tests/adoption/invitations/testdata/events/) examples for Buf. Keep RPC and event outputs separate. An unexpected Go file there stops publication for manual review. Resolve obsolete bindings deliberately. To reverse a toolchain or contract change, restore the prior pins, configuration, sources and derived files together, regenerate and run the [binding checks](../../tests/compatibility/test_bindings.py).

Keep the [Invitations specification](../../tests/adoption/invitations.api) beside its adoption example. A contract under `api/http` declares a service owner with a command and settings. The [independent product](../../tests/integration/invitations_product_test.go) regenerates routes and types and mounts them over HTTPS with a product-supplied issuer. The published HTTP history comparison covers `api/http` only. When adopting the [client contract](../../api/invitations.md), move the single input to its product owner and include it in that product's compatibility checks.

Verify actual mounted behavior and old consumers independently of generated diffs. The [contract register](../technology.md#contracts-and-trust) records tools, security boundaries and evidence. A login token alone does not grant API access. Each service authorizes its own action, including replay.

In [Invitations](../../api/invitations.md), deny a disallowed action with 403 before parsing the key, body or ID. After read admission, return the same 404 for absent, hidden and foreign objects. This replaces the earlier 403 for a hidden GET. On a POST retry, check the original invitation before disclosing either a saved result or an intent mismatch. A denied replay returns 403. Protected servers send `Cache-Control: no-store` even on early rejection and timeout. Clients must discard inaccessible results.

The resource owner [locks and rechecks membership](../../tests/authorization.md#revocation-and-recovery) on the transaction recording the effect. Successful authentication, service transport trust and an operation key cannot replace this decision. If access history is uncertain, close the affected operation until the owner reconciles it. A rollback must still honor committed revocations.

Use [CloudEvents attributes and the template NATS mapping](../../api/events/README.md) with UUIDv7 identities and immutable Protobuf payloads. Treat this as a versioned interoperability contract. Use jwt/v5 and jwkset through the shared issuer trust source for API access, with separate browser OIDC login and logout support over x/oauth2 when a browser client needs it. Require verified mutual TLS between deployed services. Retain the current loopback-only foundation until the trust profile is implemented and tested.

## Alternatives and consequences

A Go-first OpenAPI router duplicates ADR 001's HTTP ownership. Hand-maintained parallel schemas drift. JSON events improve manual inspection but introduce another schema evolution path. Contract fixtures must cover information lost during conversion and the behavior of retained event bytes.

Retire conversion once native generation preserves the tested surface. Revisit event encoding with an identified external consumer and a migration horizon. Preserve existing readers until outstanding payloads drain.
