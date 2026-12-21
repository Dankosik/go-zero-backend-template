# HTTP contract

[Contract map](../README.md) · [Reference Orders](../../services/orders/README.md)

For a protected create and read, start with the [Invitations client contract](../invitations.md). Its [goctl input](../../tests/adoption/invitations.api) lives beside the adoption example. Files in this directory belong to deployable services.

Use goctl API definitions for routes and wire types. Record authorization, body limits, media types, required fields, success and failure status codes, replay behavior and cancellation separately where the specification cannot express them. Derive and validate OpenAPI 3.0.3 from goctl Swagger output and these semantic additions. Check compatibility with oasdiff and mounted behavior under [ADR 004](../../docs/decisions/004-contracts.md).

Require service title and version. Exclude goctl's volatile `x-date` during conversion. Validate the output and compare two independent renders. See the [generation probe](../../docs/technology.md#disposable-probes).

The reference draft endpoint should preserve the earlier shop's strict behavior. Accept exactly one UTF-8 JSON object, reject duplicate, unknown and wrongly cased fields, and distinguish an explicit zero amount from omission. Bound reads even without Content-Length. Authenticate and authorize before exposing a replay. Return a stable problem code without echoing private input.

A confirmed draft and its matching replay return the same ID and snapshot. This is the [historical replay guarantee](../../docs/patterns/research/request-idempotency.md#three-promises-a-service-can-make). Changed input under the same key is a conflict. An ambiguous write directs the caller to retry with that key. Test the mounted handler, including route errors, methods, slow uploads and cancellation.
