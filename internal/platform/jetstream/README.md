# NATS JetStream

[Catalog](../README.md) · [Deployment profile](../../../deploy/nats/README.md) · [Recovery](../../../docs/architecture/messaging/recovery.md)

**Promise.** Hardened mTLS JetStream client for worker publish and single-message durable consumption. Copy [endpoint](../endpoint/endpoint.go) with this package.

## API

* **`Open(ctx, Config{...})`:**
  * `URL`: one `tls://host:port`. Lowercases host (incl. IPv6 hex) and strips leading-zero port digits for `endpoint.Target` validation only; requires DNS name or canonical unicast IP + port `1`–`65535` (no wildcards/ambiguous addresses).
  * **mTLS & routing:** File paths only (`CAFile`, `CertFile`, `KeyFile`) + exact role `InboxPrefix` (e.g. `_INBOX.example_pub`, verified via subscription probe). Ignores discovered servers; reconnects only to configured endpoint without outbound buffering.
  * **Timeouts & reconnect:** `3s` startup cap (shared with caller deadline across dial, TLS, `CONNECT`/`PONG`, inbox probe). Post-startup: `3s` dial/handshake timeout, `MaxReconnects(-1)`, `ReconnectBufSize(-1)`. CA/cert files are read synchronously pre-dial and on TLS/reconnect (socket cancel cannot interrupt blocked file reads).
* **`Publish(ctx, stream, msg)`:** Fresh NATS message with stable `ce-id` and `Nats-Msg-Id` (validate route/attributes/payload first). Enforces expected stream (`WithExpectStream`), waits ≤ `3s`, no extra no-responder retries, requires positive sequence from `stream`. Timeouts, absent/malformed ACK, server errors, or post-dispatch deadlines leave outcomes unknown (relay treats as unconfirmed; async connection-wide permission errors prove no single request). Retry with original identity/bytes (past duplicate window may allocate a new sequence).
* **`Bind(ctx, stream, durable, subject, handlerBudget)`:** Verifies durable policy: reference uses `max_batch=1` (any positive limit works for single-message pulls), `max_bytes=131072`, finite wait within max. Delayed NAK for known transient failures; bounded `DoubleAck` after confirmed commits.
* **`Drain(ctx)`:** Stop pulls and join handlers first; waits for closed callback (failure/deadline forces close, leaving delivery outcomes uncertain).

## Errors and exhaustion

* `ErrConfig`: invalid `Open` config or `Publish` args.
* `context.Canceled` / `context.DeadlineExceeded`: caller cancel/deadline in `Open` (interrupts socket/flush, closes resources).
* `ErrUnavailable`: other `Open` errors, inbox permission denial, `3s` startup timeout; `Publish` refused reconnect buffer or no-responder; `Bind` transport failure.
* `ErrRejected`: JetStream `4xx` API error with code; `ErrConsumer` / `ErrDrain`: missing/drifted durable policy / failed drain.
* **Exhaustion & ops:** Capture [max-delivery advisories](https://docs.nats.io/learn/monitoring/advisories-and-events) durably, quarantine permanent/final-attempt failures before `Term`, reconcile before retention expires ([recovery](../../../docs/architecture/messaging/recovery.md)). Verify outage, reconnect, redelivery, backlog limits, exhaustion, durable restart; monitor publish failures, pending count, oldest age, redelivery, ACK delays.
