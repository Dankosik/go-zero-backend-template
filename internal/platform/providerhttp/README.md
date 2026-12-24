# External provider HTTP helpers

[Catalog](../README.md) · [Mail delivery](../mail/README.md) · [Payments reconciliation](../../../examples/payments/README.md) · [TLS roots](../tlsroots/README.md)

**Promise.** External HTTPS provider adapters (such as [Resend](../mail/resend/client.go) and [Payments](../../../examples/payments/httpprovider/client.go)) share one standard-library transport setup, strict HTTPS base URL normalization, single-dispatch non-empty request execution and bounded response body reading without coupling domains or hiding `*http.Client`.

## What this package owns

* **`NewClient(ClientConfig) (*http.Client, error)`** builds a standard `*http.Client` for external HTTPS APIs:
  * requires a positive caller-supplied `Timeout` budget; clamps default `DialTimeout` and `TLSHandshakeTimeout` to `min(1s, Timeout)` and defaults `ResponseHeaderTimeout` to `Timeout`;
  * enforces TLS 1.2+ with `ForceAttemptHTTP2: true`, using system roots when `CAFile` is empty and [tlsroots.LoadFile](../tlsroots/roots.go) when set (distinct from internal TLS 1.3 clients such as [identity/bearer](../identity/bearer/trust.go) and [telemetry](../telemetry/telemetry.go), which require an explicit CA file);
  * disables environment proxies (`Proxy: nil`) and automatic redirects (`http.ErrUseLastResponse`) so credentials and idempotency keys never leak to an unintended hop;
  * defaults pool bounds (`MaxIdleConns = 16`, `MaxIdleConnsPerHost = 16`, `IdleConnTimeout = 30s`, `KeepAlive = 30s`) while allowing callers to set tighter limits;
  * returns `*http.Client` directly so callers invoke `client.Do` for read-only `GET` requests (with `defer resp.Body.Close()` and `ReadLimit`) and `client.CloseIdleConnections()` on graceful shutdown without interrupting in-flight calls.
* **`ParseHTTPSBaseURL(raw string) (string, error)`** validates strict `https://` syntax (rejecting userinfo, queries, fragments, whitespace including Unicode spaces, control characters, trailing colons and malformed/leading-zero/out-of-range ports) and canonicalizes the scheme, lowercase host and trimmed trailing slashes without altering valid `dedupe_scope` strings.
* **`DoNonEmpty(client *http.Client, req *http.Request, body []byte, maxResponseBytes int64) (Response, error)`** executes one mutating HTTPS request with a non-empty body, fixed `ContentLength` and `GetBody = nil` so `net/http.Transport` never issues hidden retries on reused HTTP/1.1 connections when `Idempotency-Key` is set. On transport failure it returns `ErrPreSend` only when the context was already done before `Do` or a single connection attempt (`GetConn == 1`) failed during dial, DNS or TLS handshake with zero TLS completion, connection acquisition, body read or write progress; every other failure fails closed to `ErrUnconfirmed`. When HTTP headers arrive, `DoNonEmpty` always closes `resp.Body` after reading at most `maxResponseBytes` bytes and preserves `Response.StatusCode` and `Response.Header` even when body reading returns `ErrReadFailed` or `ErrResponseTooLarge`. Raw `httptrace` hooks stay internal because neither missing callbacks nor socket writes prove provider acceptance or non-delivery.
* **`ReadLimit(r io.Reader, maxBytes int64) ([]byte, error)`** reads at most `maxBytes` bytes (preserving HTTP/1.1 keep-alive reuse once the caller closes `resp.Body` after EOF) and separates `ErrResponseTooLarge` from `ErrReadFailed`.

## What stays in adapters and workers

Adapters keep configuration schemas, secret loading (`secretfile`), `dedupe_scope` delimiters and length caps, `RequestSHA256` hashing, provider headers/auth, JSON decoding (duplicate-key rejection), identifier validation, status mapping (including `409` rules) and client log redaction. Workers and recovery commands keep retry policies, idempotency windows, read-only status inquiries and reconciliation rules.
