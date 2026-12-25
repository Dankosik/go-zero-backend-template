# Explicit TLS root bundles

[Catalog](../README.md) · [Trust setup](../../../docs/development/trust.md)

**Promise.** `tlsroots.LoadFile` loads an explicit PEM bundle from a mounted regular file (following symlinks like container secret mounts) into a fresh `*x509.CertPool`.

## Contract

* **Paths:** Rejects empty paths; every nonempty path (including `system`) names a file and never appends OS roots. Resend and Payments fall back to `x509.SystemCertPool()` only when `CAFile` is omitted; PostgreSQL, Redis, Telemetry, and issuer trust reject `CAFile: system` (use `./system` for a literal file; see [Trust setup](../../../docs/development/trust.md)).
* **File & PEM checks:** Verifies `IsRegular` pre-open and on the open descriptor (trusted mount, atomic replacement); reads initial size `+ 1` byte to detect growth; rejects size changes or zero certs parsed by `AppendCertsFromPEM`.
* **Errors & scope:** Static sentinels (`ErrNotRegular`, `ErrRead`, `ErrInvalid`) never leak paths/contents; callers own TLS version, `ServerName`, client certs, purpose, and expiry.
