# Notifications

[Shop flow](../README.md) · [Jobs](../../internal/platform/jobs/README.md)

Notifications owns delivery preferences, channel selection and attempts. Subscribe independently to a confirmed order. Store the Inbox key and the delayed notification job in one transaction. Delivery failure must not undo the order.

Use a synthetic sender in the reference system. Apply provider idempotency when available. When the provider cannot verify an uncertain send, document the duplicate risk and recovery policy.

Exercise delayed execution after restart, replay of the original event, transient failure, exhausted attempts and deliberate redrive. Keep addresses and message bodies out of logs.
