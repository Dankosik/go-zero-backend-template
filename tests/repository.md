# Repository acceptance

Run the [developer checks](../docs/development/README.md) on a clean checkout. [Foundation](foundation.md) records the earlier local validation. The repository gate adds the following requirements.

| Question | Positive observation | Failure that must remain visible |
| --- | --- | --- |
| What did Go build? | `just list-targets --json` and named files under `out/bin` and `out/linux`. Every selected tool and process links | Missing profile, hidden or disabled command, missing function main, nested module, case drift, wrong peer, shared output name or an embedded credential |
| Does the [data product](data.md) work? | Fresh export, matching YAML and command imports, real TLS logins, separate migration and a read through a Linux service image | Application DDL, missing tool, wrong identity, skipped probe or a successful ping without access to the actual query |
| Is the distribution independent? | `just verify-product` exports a new module with a single HTTP operation, its own workflow and tool inputs, then a separate worker product | Source checkout, global tool, workspace, local replacement, reference path, service identity or missing dotfile required by the product |
| Can a user edit it? | `TestAdopt` restores missing bindings and extends HTTP and RPC after an edit | Overwriting customized logic, partially applied conflicts, missing secondary role or a worker that never ticks |
| Are contracts still usable? | [Compatibility](compatibility/README.md) checks Buf FILE and mixed process pairs with an additive successor | Last schema removed, unknown source, invalid field evolution, broken operation or rollback |
| Is the image real? | [Image tests](../deploy/README.md) pull by manifest and use the actual executable and its health and business protocols | Wrong identity, root process, replaced binary, missing configuration, stale readiness, failed drain, killed worker or orphaned test resources |
| Is the scan complete? | The [security policy](../SECURITY.md) records tool versions, inventory, sources, database age and accepted risk | Missing or stale database, unparsed result, hidden finding, stale exception or secret in history or evidence |
| Can another machine verify it? | [Candidate verification](../docs/operations/release.md) checks the stored graph and restores it through two local registries | New build in place of saved content, wrong key, changed manifest, conflicting version, corrupt checksum or missing target |

## Reproduce a failure

On macOS, check that `mktemp -d` returns a directory under the system alias `/var/` and that `pwd -P` inside it starts with `/private/var/`. Remove the empty test directory. For a Dockerfile change, run `just verify-change "$BASE_SHA"` with this default temporary directory behavior. Require full checks, including scans and successful container probes on all three reference images, the worker and the data fixture. Test a custom symlink directly with Skopeo. Its policy must name the physical image directory and still reject a byte-identical copy in a sibling directory. The project exporter rejects arbitrary symlinks in destination paths.

Run `GOPRIVATE=module-marker.invalid GONOPROXY=route-marker.invalid just verify-images` from a clean checkout. In each native Syft inventory, check that neither marker nor the host cache paths appear in the descriptor. For the same manifest, compare Go symbols, packages, files, relationships and the SPDX package set. Grype must consume the exact saved inventory. On a disposable copy remove one Syft override and confirm that the image scan rejects inherited settings before sealing.

For Docker changes compare identical build-instruction, runtime label, Compose, RPC configuration and mixed generator/build patches. Check the requested and actual IDs in each batch. For stateless mounted inputs require no registry or release receipt. For build changes require scans of the built images. On a generator plus Dockerfile change require independent adoption as well.

Try a wrong entrypoint, UID zero, a missing CA bundle, mismatched peer port, absent smoke case, stalled worker, failed scanner and refused drain. Each must block the relevant check. Verify the builder, local tags and test containers are cleaned up after an interruption. Repeat on an empty cache. Record cache transfer, build, scan wait and smoke time separately. Overlapping database preparation does not add its entire duration to elapsed time.

A smoke-only edit must still pass the ordinary, foundation and smoke import boundary checks. Importing the service's own logic from its black-box probe or removing the smoke build constraint must fail before starting containers.

Check a changed probe both alone and with a workflow edit. Full source verification compares the tested tree with its base and requires changed files in the service, shared and container probe directories to participate in the smoke build. On a root commit it checks the whole probe tree. It runs vet and lint separately for ordinary, foundation and smoke builds. An ignored `os.Stat` result in a file guarded by `smoke && !foundation` must fail smoke lint even when the other two builds pass. Repeat with `golangci-lint run --timeout=6m --build-tags=smoke ./...` on the tested checkout.

Service probes and shared helpers must also participate in the static Linux amd64 smoke build with CGO disabled. A file guarded by `smoke && cgo` can participate in native lint and disappear from the executable probe. The host-side container driver only has to be active on the host.

Identify the tested commit, base, run and attempt from the CI report. Use a disposable checkout of that commit, including the original merge commit for a PR. Verify both parents before repeating the comparison. An unavailable merge ref cannot be reconstructed by checking out the contributor head alone.

Run `just verify-source BASE_SHA` for the source and contract stages. Use `just audit-tools` before the stand-alone `just security` and `just verify-images` commands. Use `just smoke S/C` for interactive debugging of one group. For the entire gate use `just pr BASE_SHA`. Each separate run creates a new report. A successful focused check cannot fill in a failed full run.

On GitHub inspect the [selected checks](../.github/workflows/README.md#profiles) and first failure. Reproduce with `just verify-change BASE_SHA` on the tested checkout. Repeat a new handwritten test, an additive Protobuf change with regenerated bindings, a generator edit and a shared Dockerfile edit on the old and new workflow. Compare stable patch IDs. Track elapsed time, job durations including cancellations and queue delay separately. Keep cache hits, runner count and unrelated revisions visible.

Run `python3 -IB tests/verification/test_profiles.py` for the template's profile and reverse-consumer regressions. Local Git replacements must leave the recorded parents and selected profile unchanged. Use a service test without concurrency-related words and require race coverage. Pair that test with approved prose and retain the same profile. A schema plus Dockerfile, or a worker template plus Dockerfile, requires full verification. A plain README change that overlaps a product destination also goes through full verification.

For concurrent integration, use separate protected bases with the same required context and strict updates. Open the same independent patches together, record each Ready timestamp and squash merge time and verify the resulting trees. Count successful changes divided by the interval from first Ready to last merge. Include replaced jobs in runner seconds. Report a manual recovery separately. Challenge the queue with a failed check, a changed head and a conflict. They must leave the corresponding PR unmerged. For main health, let a newer prose push replace a pending code push. The next health run must still exercise the code.

For compiler cache comparisons use the same service edits on both bases. Seed the compact key through a successful protected health build and time that cold run separately. Confirm exact keys, archive sizes, module and compiler restore times, ordinary and race results and both process suites. Compare total runner seconds and the full merge window. Full checks must still use the larger compiler cache. Failed or prose-only health checks must never publish a compiler cache.

* Break an inbound link or a fragment and require the documentation check to fail. Check the exported inventory against prose shortcuts.
* Remove the name of `TestPaidQuote`, add an inactive file or import another service and observe the failure. Keep the [required service cases](../dev/policy/service-tests.json) current when moving packages or renaming tests.
* Drop a generated file or break an RPC schema. Verify generation or compatibility catches it. Test a worker that cannot start and require actual ticks and shutdown from the independent consumer.
* Combine a contract and image edit and require both checks. A Rates port change must select Quotes as well and reject a mismatched client. A changed peer or an unowned server file needs the complete gate. An inactive logic file must still fail with unrelated full changes. Check the generated repository independently.
* Compare serial and parallel full runs on the same revision. A stale attempt, missing receipt or failed product must prevent successful verification. Never substitute a partial run for a full report. Track the first defects found after merge and review time percentiles after collecting representative revisions.

The attempt lock is `out/.checking`. On abrupt interruption, confirm there is no active driver before removing this empty directory. Inspect [container recovery](../deploy/README.md#recovery) before restarting on a persistent host. Previous outputs are moved under `out/previous.*`. Preserve any candidate needed for recovery before deleting your own old runs.

## Evidence boundaries

Run `python3 -IB tests/verification/test_smoke.py` to check batch and single-command results with real Go test events. Each planned `S/C`, including a command named `isolated`, must run once with one nested probe. Reject a malformed ID, a different command, an omitted child, a missing group and a second run even when Go renames it `isolated#01`. This fixture checks event handling. Container behavior requires the image checks.

Full template verification checks changed handwritten service, platform and generator packages for active inputs before the ordinary build. Repeat an inactive platform change alone and with a workflow edit. Both must fail. Batch container tests must finish one isolated run per planned ID. A passing parent, duplicate run or omitted target cannot stand in for the plan. Exact interactive teardown can run without an inventory.

The template's full source check runs the process tests twice. The ordinary run catches issues specific to normal binaries. `GOFLAGS=-race` instruments the contract tests and the services they build. Both runs must finish every required case and package. Reproduce with `go test -mod=readonly -count=1 -tags foundation ./tests/contract`, then prefix that command with `GOFLAGS=-race`. The v1 report keeps the instrumented contract suite. The ordinary process check is a prerequisite for source success.

After fetching modules, independent adoption runs both the API and the worker without external networking. Require a real HTTP result, two worker ticks, the stopped event and clean exits. The full template also checks the worker image and bootstraps the API product. Exercise the negative paths by removing a required case, skipping a smoke test, suppressing worker ticks or blocking shutdown.

The [data controls](integration/policy_test.go) exercise the real selector on separate Git comparisons, including a known Go file, SQL, adding and removing a data configuration and mixed changes. They also require the named test recorder to reject an omitted case or skip and the product runner to fail without Docker. A smoke marker split across two read buffers must still block the evidence check.

For a database release compare the executable SHA-256 and every migration notice with security.json. Check the manifest identity in image.json and smoke.json, then inspect the [schema handoff](../docs/operations/release.md#postgresql-artifacts). Repeat verification on copies with a changed binary, SQL, notice or digest. Do not repair a partial report by copying individual successes from another run.

The [four export variants](data.md#product-matrix) additionally check per-command dependencies. The recorded source SHA must match the template checkout during export. Later product checks can verify its shape and the declared composition locally. Authenticate provenance externally before release. On failed regeneration restore the matching tool and input set, preserving product edits and historical SQL.

The [Stage 2 build comparison](repository-build.md) separates warm export timings, real runtime behavior and the independent product check.

The 16 December 2026 development runs exercised a clean module with three services and two repository tools, the independent API product, loopback RPC recovery, termination with active work and a separate worker. The local Docker host was macOS arm64 with Linux amd64 emulation. The executable hashes extracted from the three template images matched the separately linked Linux binaries. Renaming the container test caused the harness to reject the empty selection. A missing service profile, a command disabled by build constraints and a private embedded asset each failed their own check. The [PR and main checks](https://github.com/Dankosik/go-zero-backend-template/actions/workflows/ci.yml) report hosted results per revision.

A status on a merge commit covers that tree. A main push is checked again after a squash merge. Local Docker Desktop or OrbStack runs can exercise the same workflow under emulation. Native Linux amd64 and actual branch protection must be checked on the hosting platform. A copied project needs its own hosted configuration. The adjacent-version tests use fixtures. Durable state, deployments, real signing authority and recovery against live providers have no coverage here.
