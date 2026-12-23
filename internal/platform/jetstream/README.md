# NATS JetStream

[Deployment profile](../../../deploy/nats/README.md)

Use `Open(ctx, Config{...})` from the worker process. Copy [endpoint](../endpoint/endpoint.go) with this package. Set `URL` to one `tls://host:port`. JetStream lowercases the host (including IPv6 hex digits) and removes leading zeros from the decimal port for `endpoint.Target` validation only. The resulting target must contain a DNS name or canonical unicast IP and a port from 1 to 65535. Replace wildcard or ambiguous numeric addresses with the broker's actual name or IP to identify one destination.

Provide `CAFile`, `CertFile` and `KeyFile`, and assign the role's exact `InboxPrefix` such as `_INBOX.example_pub`. The client checks subscription access to that prefix. Authentication uses mutual TLS. Application configuration contains file paths only. The client ignores discovered servers and reconnects to the configured endpoint without buffering outbound work.

**Startup and cancellation.** `Open` validates configuration (`ErrConfig`). Initial DNS/TCP dialing, TLS handshake, NATS `CONNECT`/`PONG` and the inbox probe share the caller's deadline and a three-second startup limit. When the caller cancels or its deadline expires, `Open` interrupts the active socket or flush, closes acquired resources and returns an error matching `context.Canceled` or `context.DeadlineExceeded`. Other connection failures, inbox permission rejections and the internal timeout return `ErrUnavailable`.

After startup the client has a separate three-second dial and handshake timeout and unlimited reconnect attempts (`MaxReconnects(-1)`, `ReconnectBufSize(-1)`). The NATS client reads local CA and certificate files synchronously before dialing and again during TLS setup, including reconnects. Socket cancellation cannot interrupt a blocked file read.

**Publish.** Pass `Publish(ctx, stream, msg)` a fresh NATS message with the same stable `ce-id` and `Nats-Msg-Id`. Validate the original route, attributes and payload before this call. The native client adds the expected stream header. Each call waits at most three seconds and performs no additional no-responder retries. Completion requires a positive sequence from the named stream. A timeout can hide a successful publish. Use the original identity and bytes on every repeat. A retry beyond the duplicate window may allocate another sequence.

The client returns `ErrUnavailable` for a refused reconnect buffer or an explicit no-responder reply and `ErrRejected` for a JetStream 4xx API error with a code. A malformed or absent confirmation, a server error, and a context deadline after dispatch all leave the outcome unknown. The relay treats these as unconfirmed. A connection-wide asynchronous permission error cannot establish the result of an individual request.

**Consume.** Use `Bind(ctx, stream, durable, subject, handlerBudget)` to check the effective durable policy. The reference deployment sets `max_batch=1`. Any positive batch limit supports the subscriber's single-message pull. Keep `max_bytes=131072` and a finite wait within the configured maximum. Use a delayed negative acknowledgement for known transient failure. Confirm a committed decision with bounded `DoubleAck`. Stop pulling and join admitted handlers before calling `Drain(ctx)`. This waits for the connection's closed callback. A drain failure or deadline forces closure and leaves delivery outcomes uncertain.

**Exhaustion.** Capture [maximum-delivery advisories](https://docs.nats.io/learn/monitoring/advisories-and-events) durably. A sequence reference can expire with stream retention. Preserve a redrive copy or resolvable pointer before expiry and confirm quarantine before treating a permanent failure as handled. Write permanent failures and final-attempt payloads to durable quarantine before terminal acknowledgement. Cover worker death on the last attempt with a retained advisory stream and independent reconciliation before payload expiry.

Verify broker outage, reconnect, redelivery, backlog limits, exhausted delivery and restart with the same durable identity. Monitor publish failures, pending messages, oldest age, redelivery and acknowledgement delays.
