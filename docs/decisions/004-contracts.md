# ADR 004 — Contract sources and compatibility

## Decision

Keep wire sources with the example that owns them. Use go-zero `.api` definitions for HTTP and Protobuf for RPC and typed, versioned events. [Foundation](../contracts/foundation.md) and [Invitations](../contracts/invitations.md) describe client-visible semantics that the generated types alone cannot express. OpenAPI conversion and compatibility with deployed consumers remain product work.

[Generation](../../dev/README.md#mapping-goctl-to-this-repository) stages goctl in a private workspace. Keep only route registration, HTTP types and Rates server dispatch. A generated placeholder can return apparent success without implementing an operation. The application owns handlers, logic, settings, assembly and operation tests. Buf and local plugins own the Go wire outputs under the example's `gen` or `internal/gen` directory. Each [RPC](../../examples/rpc/buf.gen.yaml), [Orders](../../examples/messaging/buf.gen.yaml), [Invitations events](../../examples/invitations/events/buf.gen.yaml), [Invitations RPC](../../examples/invitations/rpc/buf.gen.yaml) and [Booking RPC](../../examples/booking/rpc/buf.gen.yaml) configuration maps its own inputs.

Run `buf lint` with the [repository policy](../../buf.yaml). Verify reproducibility and actual mounted behavior separately. The [independent product](../../tests/adoption/invitations_adoption_test.go) changes its module path and regenerates the [contract](../../examples/invitations/invitations.api). Revert coupled source, tool pins, configuration and derived files together if generation fails. Products must compare changes to their supported history and exercise real older clients before rollout.

## Access and replay

Use the [Bearer verifier](../../internal/platform/identity/bearer/) for API access. Select [browser OIDC](../../internal/platform/identity/browser/) separately. A login token alone does not grant API access. Require verified mutual TLS between deployed services. Authorize the requested method and resource independently of the connection.

When a downstream unary RPC service must act on behalf of a user, use [delegation](../../internal/platform/delegation/README.md): exchange the verified user token via RFC 8693 Standard Token Exchange V2 for the receiving service's audience, never forward raw `Authorization`, cookies or `Idempotency-Key` headers, bind each allowed mTLS client DNS SAN to its unique expected Keycloak `client_id` (`azp == client_id`), require a nonempty `sid`, and keep current account, resource and replay authorization inside the receiving data owner. Background workers stay independent of live user sessions.

When HTTP entry and resource ownership live in separate services, the portal mounts both creation and the matching read path (`GET` on the returned `Location`) through owner RPCs rather than querying the owner's tables directly. On the portal, Bearer verification and token action scopes run before parsing the key, body or ID; syntactic HTTP validation stays local to avoid an extra pre-parse RPC round-trip, while the owner RPC checks current database rights before validating input, reading or writing, and rechecks rights before disclosing any saved decision or `422` mismatch. Confirmed pre-commit timeouts (`504 timeout`) and pre-handler overload or unavailability (`503 dependency_unavailable`) require the owner's explicit `write-outcome: uncommitted` trailer; any unconfirmed `Unavailable`, `ResourceExhausted` or `DeadlineExceeded` on a write retains `500 outcome_unknown`.

In [Invitations](../contracts/invitations.md), deny a disallowed action with 403 before parsing the key, body or ID. After read admission return the same 404 for absent, hidden and foreign objects. On a POST retry check access to the original invitation before disclosing a saved result or an intent mismatch. A denied replay returns 403. Protected servers send `Cache-Control: no-store` even on early rejection and timeout.

The resource owner [locks and rechecks membership](../../tests/authorization.md#revocation-and-recovery) in the transaction recording the effect. If access history is uncertain, close the affected operation until the owner reconciles it. A rollback must still honor committed revocations.

## Event evolution

Use the [Orders equality rules](../architecture/messaging/draft.md#http-outcomes-for-orders) and [binary event profile](../architecture/messaging/contracts.md). Preserve CloudEvents identity, raw occurrence time, original Protobuf bytes and original destination on resend. Reject ambiguous attributes and compare retained identity independently of attempt traces. Preserve readers while outstanding messages can return through retry or restore. Revisit encoding when an identified consumer needs a different format and the owner can bound the transition.
