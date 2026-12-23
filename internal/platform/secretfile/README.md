# Single-line secret files

[Catalog](../README.md)

`secretfile.Read` loads a single-line runtime credential (such as a PostgreSQL password, Valkey password or external provider API key) from an operator-mounted regular file, following symlinks such as container secret mounts.

## Contract

* Checks `os.Stat` before `os.Open` and re-checks `f.Stat()` on the open descriptor so directories, devices and named pipes fail closed without blocking.
* Bounds reads to 64 KiB.
* Strips at most one trailing LF (`\n`) or CRLF (`\r\n`).
* Rejects empty or whitespace-only values, bare or embedded CR/LF characters and NUL bytes (`\x00`).
* Preserves significant leading, internal and trailing spaces and tabs.
* Returns static sentinel errors (`ErrNotRegular`, `ErrRead`, `ErrInvalid`) without disclosing file paths or secret contents.
* Does not enforce operator approval file permission bits (`0o600`/owner checks remain with recovery approval loaders).
