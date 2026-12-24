# External provider HTTP helpers

[Catalog](../README.md) · [Mail delivery](../mail/README.md) · [Payments reconciliation](../../../examples/payments/README.md) · [TLS roots](../tlsroots/README.md)

**Promise.** External HTTPS provider adapters (such as [Resend](../mail/resend/client.go) and [Payments](../../../examples/payments/httpprovider/client.go)) share one standard-library transport setup, strict HTTPS base URL normalization, single-dispatch non-empty request execution and bounded response body reading without coupling domains or hiding `*http.Client`.

## What this package owns

* **`NewClient(ClientConfig) (*http.Client, error)`** takes a positive request `Timeout` and an optional `CAFile`. An empty path selects system roots. A supplied file goes through [tlsroots.LoadFile](../tlsroots/roots.go).
  * The client caps dialing and the TLS handshake at `min(1s, Timeout)` each. The request budget also covers response headers and body reads.
  * The transport requires TLS 1.2 or newer, attempts HTTP/2, ignores environment proxies and returns redirects without following them.
  * The pool holds up to 16 idle connections in total and per host. The idle timeout and TCP keep-alive interval are 30 seconds.
  * Use `client.Do` for read-only `GET` requests, read with `ReadLimit` and close the response body. Call `client.CloseIdleConnections()` on shutdown to release idle connections without interrupting active calls.
* **`ParseHTTPSBaseURL(raw string) (string, error)`** validates strict `https://` syntax (rejecting userinfo, queries, fragments, whitespace including Unicode spaces, control characters, trailing colons and malformed/leading-zero/out-of-range ports) and canonicalizes the scheme, lowercase host and trimmed trailing slashes without altering valid `dedupe_scope` strings.
* **`DoNonEmpty(client *http.Client, req *http.Request, body []byte, maxResponseBytes int64) (Response, error)`** sends a mutating HTTPS request with a non-empty body. It sets `ContentLength` and clears `GetBody` to prevent implicit retries on reused HTTP/1.1 connections when `Idempotency-Key` is set.
  * `ErrPreSend` means the context was already done before dispatch or the only connection attempt failed during dial, DNS resolution or the TLS handshake before any connection, read or write progress. Other transport failures return `ErrUnconfirmed`. Missing trace events alone cannot prove that a request went unsent.
  * After receiving response headers, the client closes the body and preserves `Response.StatusCode` and `Response.Header` even if reading the body fails.
* **`ReadLimit(r io.Reader, maxBytes int64) ([]byte, error)`** returns up to `maxBytes` bytes. It reads one extra byte to detect overflow and returns `ErrResponseTooLarge` for oversized bodies or `ErrReadFailed` for read errors. Both errors discard the partial body.

## What stays in adapters and workers

Adapters keep configuration schemas, secret loading (`secretfile`), `dedupe_scope` delimiters and length caps, `RequestSHA256` hashing, provider headers/auth, JSON decoding (duplicate-key rejection), identifier validation, status mapping (including `409` rules) and client log redaction. Workers and recovery commands keep retry policies, idempotency windows, read-only status inquiries and reconciliation rules.
