# Explicit TLS root bundles

[Catalog](../README.md)

`tlsroots.LoadFile` loads an explicit PEM certificate bundle from an operator-mounted regular file (following symlinks such as container secret mounts) into a fresh `*x509.CertPool`.

## Contract

* Rejects empty paths and the literal `"system"` keyword before touching the filesystem (`ValidPath`). Callers that allow the OS trust store for an external public provider (such as Resend or a payment gateway when `CAFile` is omitted) call `x509.SystemCertPool()` explicitly at the call site instead of passing `"system"`.
* Checks `os.Stat` before `os.Open` and re-checks `f.Stat()` on the open descriptor so directories, devices and named pipes fail closed without blocking.
* Bounds bundle reads to 1 MiB and requires `AppendCertsFromPEM` to parse at least one certificate.
* Returns static sentinel errors (`ErrNotRegular`, `ErrRead`, `ErrInvalid`) without disclosing file paths or contents.
* Keeps TLS protocol version, `ServerName`, client certificate authentication, certificate purpose and expiry policy with each client.
