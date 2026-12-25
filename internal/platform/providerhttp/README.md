# External provider HTTP helpers

[Catalog](../README.md) · [Mail delivery](../mail/README.md) · [Payments reconciliation](../../../examples/payments/README.md) · [TLS roots](../tlsroots/README.md)

**Promise.** External HTTPS adapters ([Resend](../mail/resend/client.go), [Payments](../../../examples/payments/httpprovider/client.go)) share standard-library transport setup, strict HTTPS base URL normalization, single-dispatch non-empty execution, and bounded reads without coupling domains or hiding `*http.Client`.

## API contract

| Symbol | Contract and defaults |
| --- | --- |
| `NewClient(ClientConfig) (*http.Client, error)` | Positive `Timeout` (headers + body); empty `CAFile` → system roots, else [tlsroots.LoadFile](../tlsroots/roots.go). Dial & TLS handshake each capped at `min(1s, Timeout)`. TLS 1.2+, HTTP/2 enabled, `Proxy: nil` (ignores env), `http.ErrUseLastResponse` (no redirects), max 16 idle conns total & per host, 30s idle timeout & TCP keep-alive. Read-only `GET`: `client.Do` + `ReadLimit` + body close; shutdown: `client.CloseIdleConnections()`. |
| `ParseHTTPSBaseURL(raw string) (string, error)` | Strict `https://`; rejects userinfo, query, fragment, whitespace (incl. Unicode), control chars, trailing colon, malformed/leading-zero/out-of-range ports. Canonicalizes scheme, lowercase host, trimmed trailing slashes without changing valid `dedupe_scope`. |
| `DoNonEmpty(client *http.Client, req *http.Request, body []byte, maxResponseBytes int64) (Response, error)` | Non-empty mutating HTTPS request: sets `ContentLength`, `GetBody = nil` (blocks hidden HTTP/1.1 keep-alive retries with `Idempotency-Key`). `ErrPreSend` only if ctx done pre-dispatch or single attempt failed in dial/DNS/TLS before any conn/read/write progress; else `ErrUnconfirmed` (missing trace events never prove unsent). Closes body after headers; preserves `StatusCode`/`Header` on body read error. |
| `ReadLimit(r io.Reader, maxBytes int64) ([]byte, error)` | Reads up to `maxBytes` (+1 probe byte); `ErrResponseTooLarge` on overflow, `ErrReadFailed` on I/O error (discards partial body). |

## Boundary

* **Adapters:** config, `secretfile`, `dedupe_scope` delimiters/caps, `RequestSHA256`, headers/auth, JSON decoding (duplicate-key reject), ID validation, status mapping (`409`), log redaction.
* **Workers & recovery:** retry policies, idempotency windows, read-only inquiries, reconciliation.
