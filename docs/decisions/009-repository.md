# ADR 009 — Complete command inventory and isolated image verification

**Status — accepted, 16 December 2026.** Repository maintainers own discovery, verification and distribution. Services own probes and operational contracts. This refines [003](003-distribution.md) and [007](007-release.md).

## Decision

**Compiler cache amendment, 20 December 2026.** The [ordinary service run](https://github.com/Dankosik/go-zero-backend-template/actions/runs/50627956623) spent 43 seconds restoring the full compiler cache and 7 seconds running tests. Publish the existing ordinary build from successful protected main health checks under a separate key. Only the exact service profile and main health read it. This adds one cache per input set and a cold build on the first miss. The [full verification policy](../../.github/workflows/README.md#full-runs) retains ownership of public downloads and the larger cache. Revert both workflows together to return to a single compiler cache.

**Concurrent integration amendment, 20 December 2026.** A maintainer serializes updates to reviewed heads against the live base ref. A PR's recorded base can lag the branch after another merge. Keep current green heads moving and set aside conflicting or changed revisions. The [queue procedure](../../.github/workflows/README.md#merging-several-reviews) covers dependencies and recovery.

Prose uses a locked minimal install. Test-only service edits without concurrency signals keep ordinary named tests and package checks. Isolated fixture SQL keeps history, lint and real data tests. Mixed SQL and executable changes retain full verification. A separate coalesced build on main covers the range since its own last success. Every integrity range, nightly baseline and candidate remains independent. Restore the previous planner, driver and workflow together if selection misses a defect. Revert the maintainer command separately if queue behavior regresses.

**Data verification amendment.** Changes to the [data paths](../../.github/workflows/README.md#profiles) require a full run, even when mixed with stateless inputs or removing a store. Exercise data commands on a private loopback with fresh credentials and disposable volumes. The [migration handoff](011-postgres.md) binds the scan, notices, job and actual SQL to the tested application. Keep ordinary Go tests independent of Docker.

**Focused verification amendment, 16 December 2026.** Combine checks for changed behavior on a single PR runner. Test active handwritten files in known service packages, independent of mandatory regression names. Preserve independent offline consumption on changes to shipped code. Reserve recursive product bootstrap and transfer rehearsal for complete checks. Generated repositories keep full PR verification. The [profile table](../../.github/workflows/README.md#profiles) owns current selection and rollback.

The [build PR](https://github.com/Dankosik/go-zero-backend-template/actions/runs/49790837259) spent 12 minutes 23 seconds of 24 minutes 45 seconds verifying generated consumers. Scheduled verification can overlap this work on a second disposable runner. A longer product step can still dominate latency and runner time may increase. Keep the final verifier on the template machine and compare only scanned same-attempt product evidence. A cold product and an independent candidate remain separate from reusable compilation data.

**Verification amendment, 16 December 2026.** The [profile policy](../../.github/workflows/README.md#profiles) supersedes the original unconditional PR inventory and parallel evidence exchange below. One runner selects checks from the validated merge diff. Only full verification establishes complete distribution evidence. Products keep full PR coverage. Every main push covers its own history, and scheduled full runs compare protected main to the previous successful baseline. Release candidates still require a fresh complete run.

The [parallel PR](https://github.com/Dankosik/go-zero-backend-template/actions/runs/49773123703) spent 26 seconds on documentation and 13 minutes on the isolated product before a further six minutes of final verification. Narrow profiles avoid repeated adoption and image builds. A full PR may take longer on one runner and some failures can first surface on main. Repository maintainers must restore full selection if a shortcut misses a required case. Review new export and embedded inputs against the allowed prose paths. Keep strict branch updates and the existing queue.

One service owns one primary command and may own extra workers. Identify a process by both owner and command. Treat a directory with only documentation as a placeholder. Compare the expected command layout and strict service profiles against active native and static Linux amd64 Go packages. Validate both the module and command of every linked executable. Build developer tools under a separate namespace. Only service processes receive runtime images.

Require the complete inventory behind one status. A filtered developer build can target a single command and its declared peers. Review removed commands against the base. Missing comparison history cannot establish compatibility.

The local profile remains anonymous and loopback-only. A probe joins the isolated network namespace of the executable. It uses the mounted service configuration, actual operation and termination outcome. Only the test container mounts the probe. No loopback port of a service is forwarded. Infrastructure profiles arrive with their first real dependency and a separate trust decision.

A trusted build records an OCI index, its executable manifest, configuration, layers and BuildKit provenance. The Syft inventory used by Grype is a separate signed-rehearsal input. The test-only handoff cannot authorize production. An operator must bind the candidate to an independent release identity and policy.

## Alternatives and consequences

A manual list drifts and a bare Go wildcard omits inactive commands. A local Git worktree can contain edits absent from the committed distribution. Clean verification therefore uses an exact commit and creates a separate product using the same tooling.

Product adoption took about 12 of 24 minutes in [the first documentation run after the repository changes](https://github.com/Dankosik/go-zero-backend-template/actions/runs/49761358527). Run it alongside source and documentation checks. Accept only matching, scanned evidence from one attempt. Rebuild tools on the final runner and keep the Linux binaries, image comparison and rehearsal together. This trades an additional install for independent runners without transporting executables. Cache public module downloads through the Go proxy protocol only. Keep the cold product test and advisory refresh independent of the cache.

Keep strict branch protection. On personal repositories serialize updates to reviewed heads from a trusted checkout. Revert the workflow and driver together to restore serial verification. Rerun the whole workflow after a rollback.

Publishing ports or adding an HTTP proxy would weaken the local trust boundary. Reconsider separate listeners when a real caller needs routable networking, with authentication and TLS tests. Native libraries, additional architectures and independent SDK consumers need their own runtime and compatibility evidence. Revert locks, profiles, generator inputs, generated files, checks and image configuration together. Existing products adopt such changes through reviewed updates.

See [verification](../../tests/repository.md), [delivery](../../.github/workflows/README.md) and [recovery](../operations/release.md).
