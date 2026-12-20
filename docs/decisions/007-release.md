# ADR 007 — Independent release and rollback window

**Status — accepted direction, 16 December 2026.** Repository maintainers own build evidence and starter upgrades. Service owners approve runtime migrations. Adopters authorize promotion.

## Decision

**Offline receipt, 20 December 2026.** Check the full candidate ID and version against the release schema before running build and audit work. Require a dispatch on protected main before hosted setup. A receiver can use a separately trusted verifier, schema, Python and Cosign. Keep the sealed v1 bytes and scope unchanged. Restore the earlier invocation and producer together if a transfer becomes unreadable, preserving the original evidence.

Build an immutable OCI image for each deployable service command. Build repository tools separately. Promote the tested digest with provenance, SBOM and signature verification. Keep ordinary Go development independent of the hosted runner. Test the current and immediately preceding releases together, including both RPC directions, rollback and outstanding work. Support one starter upgrade step at a time through a reviewed three-way patch.

[ADR 009](009-repository.md) defines the first [offline handoff](../operations/release.md). Its ephemeral signing key has no authority outside the rehearsal. Use the actual preceding service release when one exists. A synthetic predecessor cannot authorize rollback.

A retained event, job, replay record or promised public contract can outlive that window. Keep readers until the longest relevant horizon closes. Expand storage first. When old binaries can no longer read current state, fence writes and repair forward. See [build and recovery](../technology.md#build-and-operations).

Use Syft and Grype for the shared digest inventory and image scan, Cosign for signing, and a separate trusted promotion workflow. Use pgBackRest and the NATS CLI as the self-hosted recovery reference. Keep effects fenced until producer, stream, consumer and provider records reconcile.

## Alternatives and consequences

A shared release train simplifies version tests but couples services. Unlimited version skew makes verification unbounded. Reconsider the window for independent external SDKs, long-lived offline clients or contractual support. Require an owner and a tested compatibility matrix before widening it. Rehearse a restore against outstanding obligations before making loss or recovery promises.
