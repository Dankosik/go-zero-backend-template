# ADR 004 — Contract sources and compatibility

## Decision

Keep wire sources with their owning example: go-zero `.api` for HTTP, Protobuf for RPC and versioned events. [Foundation](../contracts/foundation.md) and [Invitations](../contracts/invitations.md) define client semantics beyond generated types; OpenAPI conversion and consumer compatibility stay product work.

* **Staged goctl:** [Generation](../../dev/README.md#mapping-goctl-to-this-repository) runs goctl in a private workspace, keeping only routes, HTTP types, and Rates server dispatch (stubs can report false success). Applications own handlers, logic, settings, assembly, and operation tests.
* **Buf ownership:** Buf and local plugins own Go outputs under each example's `gen` or `internal/gen` via five maps: [RPC](../../examples/rpc/buf.gen.yaml), [Orders](../../examples/messaging/buf.gen.yaml), [Invitations events](../../examples/invitations/events/buf.gen.yaml), [Invitations RPC](../../examples/invitations/rpc/buf.gen.yaml), and [Booking RPC](../../examples/booking/rpc/buf.gen.yaml).
* **Lint and rollback:** Run `buf lint` with [repository policy](../../buf.yaml); test reproducibility and mounted behavior separately. [Adoption tests](../../tests/adoption/invitations_adoption_test.go) change module path and regenerate [invitations.api](../../examples/invitations/invitations.api). Revert coupled contracts, tool pins, configs, and generated files together on failure; test older clients before rollout.

## Access and replay

* **Identity separation:** Use [Bearer](../../internal/platform/identity/bearer/) for APIs and [browser OIDC](../../internal/platform/identity/browser/) separately (login tokens grant no API access). Require verified mTLS between services and authorize methods and resources independently of transport.
* **User delegation:** Downstream user-context unary RPCs use [delegation](../../internal/platform/delegation/README.md): RFC 8693 Standard Token Exchange V2 for receiver audience; never forward raw `Authorization`, cookies, or `Idempotency-Key`; bind each allowed mTLS DNS SAN to its unique Keycloak `client_id` (`azp == client_id`); require nonempty `sid`; keep account, resource, and replay checks in the data owner. Workers stay independent of user sessions.
* **Portal vs. owner RPCs:** Split HTTP portals mount creation and `GET` on returned `Location` via owner RPCs (no direct owner table queries). Portals check Bearer auth/scopes pre-parse and validate HTTP syntax locally; owners check current DB rights before validating, reading, or writing, and recheck before disclosing saved decisions or `422` mismatches.
* **Write uncertainty:** Confirmed pre-commit `504 timeout` and pre-handler `503 dependency_unavailable` require the owner's `write-outcome: uncommitted` trailer; unconfirmed `Unavailable`, `ResourceExhausted`, or `DeadlineExceeded` on writes keeps `500 outcome_unknown`.
* **Invitations and revocation:** See [Invitations HTTP contract](../contracts/invitations.md) for route `400`/`403`/`404`, replay, and `Cache-Control: no-store` rules. Owners [lock and recheck membership](../../tests/authorization.md#revocation-and-recovery) inside the effect transaction; uncertain access closes the operation until reconciled, and rollbacks honor committed revocations.

## Event evolution

Follow [Orders equality](../architecture/messaging/contracts.md#http-outcomes-for-orders) and the [binary event profile](../architecture/messaging/contracts.md): preserve CloudEvents ID, raw occurrence time, original Protobuf bytes, and destination on resend; reject ambiguous attributes; compare retained identity independently of traces. Retain readers while retries or restores can return older messages; revisit encoding only for an identified consumer with a bounded transition.
