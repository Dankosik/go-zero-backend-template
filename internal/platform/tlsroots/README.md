# Explicit TLS root bundles

[Catalog](../README.md)

`tlsroots.LoadFile` loads an explicit PEM certificate bundle from an operator-mounted regular file (following symlinks such as container secret mounts) into a fresh `*x509.CertPool`.

## Contract

* Rejects empty paths. Every nonempty path, including `system`, names a file. Loading a file never adds the OS trust store.
* Resend and Payments use `x509.SystemCertPool()` only when `CAFile` is omitted. Redis, Telemetry and issuer trust reject the ambiguous setting `CAFile: system`. To supply a file with that name, use an explicit path such as `./system`.
* Requires a regular file before opening it and checks the open descriptor again. Use a trusted mount and replace bundles atomically.
* Reads the bundle in memory up to its initial size plus one byte to detect growth. Rejects a length change or a bundle where `AppendCertsFromPEM` cannot parse any certificate.
* Returns static sentinel errors (`ErrNotRegular`, `ErrRead`, `ErrInvalid`) without disclosing file paths or contents.
* Keeps TLS protocol version, `ServerName`, client certificate authentication, certificate purpose and expiry policy with each client.
