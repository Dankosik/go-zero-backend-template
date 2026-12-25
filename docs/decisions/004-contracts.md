# ADR 004 — Contract sources, identity boundaries, and evolution

## Decision

Keep wire contracts next to the service that owns them—HTTP API definitions for REST and Protobuf schemas for unary RPC and versioned events—and generate only derived wire bindings with standard tooling. Applications own handlers, business logic, configuration, assembly, and operation tests.

* **Strict public boundaries:** Enforce strict JSON decoding on state-changing HTTP routes (rejecting unknown keys, duplicate keys, malformed UTF-8, trailing documents, and ambiguous absence versus zero) and emit uniform RFC 9457 problem responses without leaking internal causes or addresses.
* **Contract discipline:** Lint and check breaking schema changes against supported releases; reserve removed Protobuf tags and names; treat schema diffs as necessary but insufficient because they miss authorization, semantics, and latency rules.

## Identity, delegation, and replay

* **Strict identity separation:** Separate API Bearer access tokens, browser OIDC sessions, and workload-to-workload mTLS. Login/ID tokens grant no API access, and workload certificates grant no end-user permissions.
* **Explicit user delegation:** When a service invokes a downstream owner RPC on behalf of an end user, exchange the token explicitly for the target audience (RFC 8693) over verified mTLS binding each allowed peer identity to its authorized client identity. Never forward raw user `Authorization` headers, browser cookies, or caller idempotency keys blindly. Background workers remain independent of user sessions.
* **Authorization order:** Authenticate and check operation scope before parsing protected request bodies; verify current resource permissions in the data owner before reading, writing, or disclosing saved idempotent outcomes or payload-mismatch conflicts.
* **Write uncertainty:** Map confirmed pre-commit timeouts and pre-execution unavailability distinctly from unconfirmed writes; any write whose commit outcome cannot be verified must surface as an unknown outcome so callers reconcile under the original idempotency key rather than inventing a new one.

## Event evolution

* **Immutable occurrences:** Events carry a stable occurrence identity, original occurrence timestamp, versioned schema metadata, and immutable binary Protobuf payload bytes preserved verbatim across retries and redrives.
* **Reader-first evolution:** Deploy compatible decoders before enabling writers of new schemas, and keep older readers alive while retries, quarantines, or backup restores can still deliver older payloads. Introduce a new versioned subject or event type for breaking semantic changes.
