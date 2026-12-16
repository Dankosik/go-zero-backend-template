# HTTP contract

[Contract map](../README.md) · [Reference Orders](../../services/orders/README.md)

Use goctl API definitions for routes and wire types. Record authorization, body limits, media types, required fields, success and failure status codes, replay behavior and cancellation separately where the specification cannot express them.

The reference draft endpoint should preserve the earlier shop's strict behavior. Accept exactly one UTF-8 JSON object, reject duplicate, unknown and wrongly cased fields, and distinguish an explicit zero amount from omission. Bound reads even without Content-Length. Authenticate and authorize before exposing a replay. Return a stable problem code without echoing private input.

A confirmed draft and its matching replay return the same ID and snapshot. Changed input under the same key is a conflict. An ambiguous write directs the caller to retry with that key. Test the mounted handler, including route errors, methods, slow uploads and cancellation.
