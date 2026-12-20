# Repository acceptance

Run the [developer checks](../docs/development/README.md) on a clean checkout. [Foundation](foundation.md) records the earlier local validation. The repository gate adds the following requirements.

| Question | Positive observation | Failure that must remain visible |
| --- | --- | --- |
| What did Go build? | `just list-targets --json` and named files under `out/bin` and `out/linux`. Every selected tool and process links | Missing profile, hidden or disabled command, missing function main, nested module, case drift, wrong peer, shared output name or an embedded credential |
| Does the [data product](data.md) work? | Fresh export, matching YAML and command imports, real TLS logins, separate migration and a read through a Linux service image | Application DDL, missing tool, wrong identity, skipped probe or a successful ping without access to the actual query |
| Was Messaging exercised? | `just messaging` runs the [named packages and cases](../dev/policy/messaging-tests.txt) with disposable PostgreSQL and JetStream. Check both the saved outcome and the next delivery. | Missing infrastructure, skipped case, changed package, duplicate effect, lost durable work or an incompatible retained reader |
| Is the distribution independent? | `just verify-product` exports a new module with a single HTTP operation, its own workflow and tool inputs, then a separate worker product | Source checkout, global tool, workspace, local replacement, reference path, service identity or missing dotfile required by the product |
| Can a user edit it? | `TestAdopt` restores missing bindings and extends HTTP and RPC after an edit | Overwriting customized logic, partially applied conflicts, missing secondary role or a worker that never ticks |
| Are contracts still usable? | [Compatibility](compatibility/README.md) checks Buf FILE and mixed process pairs with an additive successor | Last schema removed, unknown source, invalid field evolution, broken operation or rollback |
| Is the image real? | [Image tests](../deploy/README.md) pull by manifest and use the actual executable and its health and business protocols | Wrong identity, root process, replaced binary, missing configuration, stale readiness, failed drain, killed worker or orphaned test resources |
| Is the scan complete? | The [security policy](../SECURITY.md) records tool versions, inventory, sources, database age and accepted risk | Missing or stale database, unparsed result, hidden finding, stale exception or secret in history or evidence |
| Can another machine verify it? | [Candidate verification](../docs/operations/release.md) checks the stored graph and restores it through two local registries | New build in place of saved content, wrong key, changed manifest, conflicting version, corrupt checksum or missing target |

## Reproduce a failure

For Docker changes compare identical build-instruction, runtime label, Compose, RPC configuration and mixed generator/build patches. Check the requested and actual IDs in each batch. For mounted inputs require no registry or release receipt. For build changes require scans of the built images. On a generator plus Dockerfile change require independent adoption as well.

Try a wrong entrypoint, UID zero, a missing CA bundle, mismatched peer port, absent smoke case, stalled worker, failed scanner and refused drain. Each must block the relevant check. Verify the builder, local tags and test containers are cleaned up after an interruption. Repeat on an empty cache. Record cache transfer, build, scan wait and smoke time separately. Overlapping database preparation does not add its entire duration to elapsed time.

A smoke-only edit must still pass the ordinary, foundation and smoke import boundary checks. Importing the service's own logic from its black-box probe or removing the smoke build constraint must fail before starting containers.

Identify the tested commit, base, run and attempt from the CI report. Use a disposable checkout of that commit, including the original merge commit for a PR. Verify both parents before repeating the comparison. An unavailable merge ref cannot be reconstructed by checking out the contributor head alone.

Run `just verify-source BASE_SHA` for the source and contract stages. Use `just audit-tools` before the stand-alone `just security` and `just verify-images` commands. Use `just smoke S/C` for interactive debugging of one group. For the entire gate use `just pr BASE_SHA`. Each separate run creates a new report. A successful focused check cannot fill in a failed full run.

On GitHub inspect the [selected checks](../.github/workflows/README.md#profiles) and first failure. Reproduce with `just verify-change BASE_SHA` on the tested checkout. Repeat a new handwritten test, an additive Protobuf change with regenerated bindings, a generator edit and a shared Dockerfile edit on the old and new workflow. Compare stable patch IDs. Track elapsed time, job durations including cancellations and queue delay separately. Keep cache hits, runner count and unrelated revisions visible.

For concurrent integration, use separate protected bases with the same required context and strict updates. Open the same independent patches together, record each Ready timestamp and squash merge time and verify the resulting trees. Count successful changes divided by the interval from first Ready to last merge. Include replaced jobs in runner seconds. Report a manual recovery separately. Challenge the queue with a failed check, a changed head and a conflict. They must leave the corresponding PR unmerged. For main health, let a newer prose push replace a pending code push. The next health run must still exercise the code.

* Break an inbound link or a fragment and require the documentation check to fail. Check the exported inventory against prose shortcuts.
* Remove the name of `TestPaidQuote`, add an inactive file or import another service and observe the failure. Keep the [required service cases](../dev/policy/service-tests.json) current when moving packages or renaming tests.
* Drop a generated file or break an RPC schema. Verify generation or compatibility catches it. Test a worker that cannot start and require actual ticks and shutdown from the independent consumer.
* Combine a contract and image edit and require both checks. A Rates port change must select Quotes as well and reject a mismatched client. A changed peer or an unowned server file needs the complete gate. An inactive logic file must still fail with unrelated full changes. Check the generated repository independently.
* Compare serial and parallel full runs on the same revision. A stale attempt, missing receipt or failed product must prevent successful verification. Never substitute a partial run for a full report. Track the first defects found after merge and review time percentiles after collecting representative revisions.

The attempt lock is `out/.checking`. On abrupt interruption, confirm there is no active driver before removing this empty directory. Inspect [container recovery](../deploy/README.md#recovery) before restarting on a persistent host. Previous outputs are moved under `out/previous.*`. Preserve any candidate needed for recovery before deleting your own old runs.

## Evidence boundaries

The [selection controls](integration/policy_test.go) exercise separate Git comparisons for a known Go file, event schema, fixture SQL, mixed changes, distribution inputs and adding or removing a data or broker configuration. They also require the named test recorder to reject an omitted case or skip and the product runner to fail without Docker. A smoke marker split across two read buffers must still block the evidence check.

The [Messaging controls](compatibility/test_checks.py) use a disposable Go module to check subtest selection under `testdata`. They challenge the release reader with missing, skipped, misplaced and stale results. A complete template run must include both Data and Messaging in `out/reports/checks.json`. Compare suite names, packages and pass records with the checked-out policies. Check the [workflow](../.github/workflows/README.md#required-gate) on the tested merge separately from main integrity and main health. Only the full candidate procedure seals a handoff for a specific digest.

For a database release compare the executable SHA-256 and every migration notice with security.json. Check the manifest identity in image.json and smoke.json, then inspect the [schema handoff](../docs/operations/release.md#postgresql-artifacts). Repeat verification on copies with a changed binary, SQL, notice or digest. Do not repair a partial report by copying individual successes from another run.

Run `go test -tags messaging -count=1 -timeout 15m -run '^TestMessagingSmokeImages$' ./tests/integration` with the locked generation tools and a local Docker daemon. The [image check](integration/messaging_images_test.go) exports a product, adds Solo and installs an isolated fixture. It builds six images. Catalog and Solo have no stores. Orders accepts drafts with JetStream offline. Its relay must publish those exact drafts from the same database. Audit uses a separate database and a test publisher, then the recovery image must finish a pass with Audit stopped. This check covers each owner's images separately. The independent process test covers the full path across owners. Repair and redrive require explicit operator decisions and have their own tests.

The [smoke driver](../deploy/README.md#durable-workers) writes `runtime.json` for each locally built image in a batch. The test validates these records against the actual inventory and rejects removed checks, a changed role and tick evidence for a durable worker. Candidate verification separately requires `smoke.json` for the admitted image and migration digests.

The Orders drain case holds Catalog across TERM until readiness and a new request both return 503. It then releases the offer, requires HTTP 201 for the original draft and waits for listener closure. This order preserves the 900 ms database reserve inside the two-second request budget. The independent quote and generated API checks still hold their RPCs until listener closure.

The [four export variants](data.md#product-matrix) additionally check per-command dependencies. The recorded source SHA must match the template checkout during export. Later product checks can verify its shape and the declared composition locally. Authenticate provenance externally before release. On failed regeneration restore the matching tool and input set, preserving product edits and historical SQL.

The [Stage 2 build comparison](repository-build.md) separates warm export timings, real runtime behavior and the independent product check.

The 16 December 2026 development runs exercised a clean module with three services and two repository tools, the independent API product, loopback RPC recovery, termination with active work and a separate worker. The local Docker host was macOS arm64 with Linux amd64 emulation. The executable hashes extracted from the three template images matched the separately linked Linux binaries. Renaming the container test caused the harness to reject the empty selection. A missing service profile, a command disabled by build constraints and a private embedded asset each failed their own check. The [PR and main checks](https://github.com/Dankosik/go-zero-backend-template/actions/workflows/ci.yml) report hosted results per revision.

A status on a merge commit covers that tree. A main push is checked again after a squash merge. Local Docker Desktop or OrbStack runs can exercise the same workflow under emulation. Native Linux amd64 and actual branch protection must be checked on the hosting platform. A copied project needs its own hosted configuration. The adjacent-version tests use fixtures. Durable state, deployments, real signing authority and recovery against live providers have no coverage here.
