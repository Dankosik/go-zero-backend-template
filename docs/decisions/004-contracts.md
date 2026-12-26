# ADR 004 — Contract sources, identity boundaries, and evolution

## Decision

Keep wire contracts next to the service that owns them—**OpenAPI** specifications for external HTTP APIs and **Protobuf** schemas for unary gRPC and versioned events—and generate only derived wire bindings with standard tooling. Applications own handlers, business logic, configuration, assembly, and operation tests.

* **OpenAPI-first HTTP:** Describe external HTTP operations, request/response models, RFC 9457 problem schemas, idempotency headers, and security schemes in OpenAPI so frontend clients and Go server bindings share one source of truth. Keep operations shared by all profiles in the common contract. A profile that adds an operation owns a separate extension and mounts it alongside the common routes.
* **One response owner:** Generate standard HTTP routing and parameter bindings. A typed JSON adapter can enforce input limits and dispatch to the product's success writer or error mapping. Direct handlers retain the same authorization order and own their input checks and response. Once either path writes a response, the caller must leave it intact.
* **Strict public boundaries:** Enforce strict JSON decoding on state-changing HTTP routes (rejecting unknown keys, duplicate keys, malformed UTF-8, trailing documents, and ambiguous absence versus zero) and emit uniform RFC 9457 problem responses—including on parameter-binding failures—without leaking internal causes or addresses.
* **Contract discipline:** Lint and check breaking schema changes against supported releases; reserve removed Protobuf tags and names; treat schema diffs as necessary but insufficient because they miss authorization, semantics, and latency rules.

## Identity, delegation, and replay

* **Strict identity separation:** Separate API Bearer access tokens, browser OIDC sessions, and workload-to-workload mTLS. Login/ID tokens grant no API access, and workload certificates grant no end-user permissions.
* **Provider-neutral OIDC discovery and multi-algorithm verification:** Discover authorization, token, JWKS, and end-session endpoints from standard OIDC metadata for any canonical HTTPS issuer rather than assuming provider-specific paths. Verify asymmetric signatures across RSA, ECDSA, and EdDSA with bounded clock-skew leeway, strict algorithm allowlists (forbidding symmetric and unsigned algorithms), and explicit TLS trust roots supporting both private PEM bundles and system CAs.
* **Lean in-process browser BFF:** Carry short-lived PKCE and logout return state in authenticated, encrypted host-only cookies so unauthenticated flows never write to PostgreSQL. Store only opaque server-side session handles and subject/session bindings in PostgreSQL—never OAuth access or refresh tokens—so active browser sessions stay available during identity-provider outages while Back-Channel Logout revokes matching sessions immediately. Enforce cross-origin protection on unsafe browser requests using Fetch Metadata and Origin validation, failing closed when both headers are absent.
* **Explicit user delegation:** When a service invokes a downstream owner RPC on behalf of an end user, exchange the token explicitly at the discovered token endpoint for the target audience (RFC 8693) over verified mTLS binding each allowed peer identity to its authorized client identity. Never forward raw user `Authorization` headers, browser cookies, or caller idempotency keys blindly. Background workers remain independent of user sessions.
* **Bearer-protected APIs** take each method and path from OpenAPI. Registration fails at startup if a generated operation lacks an explicit Bearer requirement or its scopes differ from the service policy. Authenticate and check scopes before binding request parameters or reading the body. The data owner verifies current resource permissions before reading, writing, or disclosing saved idempotent outcomes or payload-mismatch conflicts.
* **Write uncertainty:** Map confirmed pre-commit timeouts and pre-execution unavailability distinctly from unconfirmed writes; any write whose commit outcome cannot be verified must surface as an unknown outcome so callers reconcile under the original idempotency key rather than inventing a new one.

## Client recovery

Give each protected operation a stable identifier and one explicit Bearer rule with its required scopes. Describe the request, response headers, success body and machine-readable failures in the service specification. Generate the bindings, register the handler with its matching policy, then exercise the mounted route with an authorized caller and a denied caller. Verify the response against the contract and regenerate again to catch drift.

Before the first write, save the operation key, account, tenant and original parameters including any preconditions. A replay restores a past decision. Follow the returned resource link to read current state. The product owns the replay window and must make it known to callers before they automate recovery.

Use HTTP status and problem code together. Titles are display text. A 5xx alone never authorizes a retry.

| Observation | Client action |
| --- | --- |
| Lost response or `outcome_unknown` | Check the original resource if known. Within the guaranteed window, replay only the same authorized request with the original key. |
| `idempotency_in_progress` | Wait before checking the same operation. Bound the total wait. |
| `idempotency_payload_mismatch` | Stop and identify which intent owns the key. |
| `version_conflict` on a conditional write | Read the current resource and resolve the edit before making a new decision. Never advance the precondition silently. |
| `forbidden` | Stop. Revoked access may hide a successful earlier write. |
| `internal`, an unfamiliar outcome or an uncertain replay window | Keep the request for reconciliation. Do not start a replacement operation automatically. |

## Asynchronous results

Return an acceptance receipt with a stable resource link once the request and its required work are durable. Replaying a payment restores that acceptance even after settlement. Check the current owner on both replay and read. The local Payments demo shares a configured identity. Products must authenticate each caller, authorize the order and obtain the amount from a trusted source.

Read the linked payment for the current result. Follow the polling delay only within the client's wait budget. If the budget expires or the payment enters review, stop polling and keep the link for reconciliation. The original payment may still settle. A confirmed payment alone says nothing about inventory or shipment. Keep provider evidence and raw reasons private.

## Event evolution

* **Immutable occurrences:** Events carry a stable occurrence identity, original occurrence timestamp, versioned schema metadata, and immutable binary Protobuf payload bytes preserved verbatim across retries and redrives.
* **Reader-first evolution:** Deploy compatible decoders before enabling writers of new schemas, and keep older readers alive while retries, quarantines, or backup restores can still deliver older payloads. Introduce a new versioned subject or event type for breaking semantic changes.
