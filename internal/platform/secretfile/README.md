# Single-line secret files

[Catalog](../README.md)

**Promise.** `secretfile.Read` loads a single-line runtime credential (PostgreSQL/Valkey password, provider API key) from a mounted regular file, following symlinks (e.g. container secret mounts).

## Contract

* **File checks:** Verifies `IsRegular` pre-open and on the open descriptor; use a trusted mount with atomic replacement.
* **Bounded read:** Reads up to initial size `+ 1` byte into memory to detect growth; rejects any size change during read (provider owns max length).
* **Parsing:** Strips at most one trailing LF (`\n`) or CRLF (`\r\n`); keeps significant leading/internal/trailing spaces and tabs; rejects empty/whitespace-only values, bare/embedded CR/LF, and NUL (`\x00`).
* **Errors & scope:** Static sentinels (`ErrNotRegular`, `ErrRead`, `ErrInvalid`) never leak paths/contents; skips mode/owner checks (`0o600`/owner stay in recovery approval loaders).
