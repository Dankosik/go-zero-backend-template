# ADR 009 — Complete command inventory and isolated image verification

**Status — accepted, 16 December 2026.** Repository maintainers own discovery, verification and distribution. Services own probes and operational contracts. This refines [003](003-distribution.md) and [007](007-release.md).

## Decision

**Bounded verification profiles, 20 December 2026.** The [profile table](../../.github/workflows/README.md#profiles) replaces the combined selection rules below. Select one path using the recorded Git objects. Ignore local replacement refs when reading the commit, parents, diff and blobs. Service changes always receive race coverage. Use full verification for mixed or unrecognized changes and all product PRs. Keep the distinction between mounted runtime checks and scanned builds. Both local PR commands check documentation. If a focused profile misses a case, require full for that class, then restore the selector, driver and workflow together after the regression passes.

**Smoke coverage, 20 December 2026.** Full source checks require changed smoke files to be active and lint the entire smoke build, including the shared probe helpers. Keep ordinary, foundation and smoke tags separate. Combining tags excludes files with negative constraints. Vet alone misses unchecked results. Revert the probe changes and the gate together if a supported build stops working.

**Complete process coverage, 20 December 2026.** Require the ordinary process suite and the instrumented contract suite before reporting full template source success. Run the independent worker offline as well as in a verified image. Keep the existing v1 suite names and serialized checks. Offline readers of historical receipts cannot infer the extra prerequisites. Roll back the driver and collector together and retain focused checks until the full gate proves the same behavior.

**Serial by default, 20 December 2026.** A scheduled full run uses one verification runner. Request a second runner explicitly for a manual full template check. A warm [serial run](https://github.com/Dankosik/go-zero-backend-template/actions/runs/49809300186) took 1,178 seconds and the [parallel run](https://github.com/Dankosik/go-zero-backend-template/actions/runs/49809312743) took 883 on the same revision. Total job time rose from 1,173 to 1,741 seconds in that pair. The product producer must finish successfully before the template accepts its receipt. Only serial full template checks on protected main may populate shared caches. If the handoff fails, start a new manual run with `parallel` disabled.

**Scan ownership, 20 December 2026.** The driver may reuse one completed commit-range check only inside the same invocation with identical inputs. Keep each scan of mutable files and reject incomplete inventories. No previous attempt supplies an exemption. Keep the optional maintainer merge queue outside CI and product exports because the required check itself cannot serialize reviewed heads and parent updates. Revert the scanner and driver together if the identity check changes.

**Data verification amendment.** Changes to the [data paths](../../.github/workflows/README.md#profiles) require a full run, even when mixed with stateless inputs or removing a store. Exercise data commands on a private loopback with fresh credentials and disposable volumes. The [migration handoff](011-postgres.md) binds the scan, notices, job and actual SQL to the tested application. Keep ordinary Go tests independent of Docker.

**Focused verification amendment, 16 December 2026.** Combine checks for changed behavior on a single PR runner. Test active handwritten files in known service packages, independent of mandatory regression names. Preserve independent offline consumption on changes to shipped code. Reserve recursive product bootstrap and transfer rehearsal for complete checks. Generated repositories keep full PR verification. The [profile table](../../.github/workflows/README.md#profiles) owns current selection and rollback.

The [build PR](https://github.com/Dankosik/go-zero-backend-template/actions/runs/49790837259) spent 12 minutes 23 seconds of 24 minutes 45 seconds verifying generated consumers. This motivated the former two-runner schedule. Today only an explicit manual request overlaps adoption with template checks. A longer product step can still dominate latency and runner time may increase. Keep the final verifier on the template machine and compare only scanned same-attempt product evidence. A cold product and an independent candidate remain separate from reusable compilation data.

**Verification amendment, 16 December 2026.** The [profile policy](../../.github/workflows/README.md#profiles) supersedes the original unconditional PR inventory and parallel evidence exchange below. One runner selects checks from the validated merge diff. Only full verification establishes complete distribution evidence. Products keep full PR coverage. Every main push covers its own history, and scheduled full runs compare protected main to the previous successful baseline. Release candidates still require a fresh complete run.

The [parallel PR](https://github.com/Dankosik/go-zero-backend-template/actions/runs/49773123703) spent 26 seconds on documentation and 13 minutes on the isolated product before a further six minutes of final verification. Narrow profiles avoid repeated adoption and image builds. A full PR may take longer on one runner and some failures can first surface on main. Repository maintainers must restore full selection if a shortcut misses a required case. Review new export and embedded inputs against the allowed prose paths. Keep strict branch updates and the existing queue.

One service owns one primary command and may own extra workers. Identify a process by both owner and command. Treat a directory with only documentation as a placeholder. Compare the expected command layout and strict service profiles against active native and static Linux amd64 Go packages. Validate both the module and command of every linked executable. Build developer tools under a separate namespace. Only service processes receive runtime images.

Require the complete inventory behind one status. A filtered developer build can target a single command and its declared peers. Review removed commands against the base. Missing comparison history cannot establish compatibility.

The local profile remains anonymous and loopback-only. A probe joins the isolated network namespace of the executable. It uses the mounted service configuration, actual operation and termination outcome. Only the test container mounts the probe. No loopback port of a service is forwarded. Infrastructure profiles arrive with their first real dependency and a separate trust decision.

A trusted build records an OCI index, its executable manifest, configuration, layers and BuildKit provenance. The Syft inventory used by Grype is a separate signed-rehearsal input. The test-only handoff cannot authorize production. An operator must bind the candidate to an independent release identity and policy.

Syft can record the host's Go and Maven cache paths and private module routing even when those lookups are disabled. Set neutral values for those inactive fields only in the Syft process. Check the recorded settings before Grype consumes the original inventory. Preserve the bytes of signed v1 archives and review older metadata before sharing.

## Alternatives and consequences

A manual list drifts and a bare Go wildcard omits inactive commands. A local Git worktree can contain edits absent from the committed distribution. Clean verification therefore uses an exact commit and creates a separate product using the same tooling.

Product adoption took about 12 of 24 minutes in [the first documentation run after the repository changes](https://github.com/Dankosik/go-zero-backend-template/actions/runs/49761358527). In a manual parallel run, the product job can run alongside source and documentation checks. Accept only matching, scanned evidence from one attempt. Rebuild tools on the final runner and keep the Linux binaries, image comparison and rehearsal together. This trades an additional install for independent runners without transporting executables. Cache public module downloads through the Go proxy protocol only. Keep the cold product test and advisory refresh independent of the cache.

Keep strict branch protection. On personal repositories serialize updates to reviewed heads from a trusted checkout. If the verification implementation needs a rollback, revert the workflow and driver together and rerun the whole workflow.

Publishing ports or adding an HTTP proxy would weaken the local trust boundary. Reconsider separate listeners when a real caller needs routable networking, with authentication and TLS tests. Native libraries, additional architectures and independent SDK consumers need their own runtime and compatibility evidence. Revert locks, profiles, generator inputs, generated files, checks and image configuration together. Existing products adopt such changes through reviewed updates.

See [verification](../../tests/repository.md), [delivery](../../.github/workflows/README.md) and [recovery](../operations/release.md).
