# Repository acceptance

Start with [the developer checks](../docs/development/README.md) and the [workflow guide](../.github/workflows/README.md). Run clean comparisons against a distinct ancestor of the tested commit. Use the actual merge tree to reproduce a hosted PR failure.

| Behavior | Positive observation | Failure that must remain visible |
| --- | --- | --- |
| Commands | `just list-targets --json` matches the linked binaries under `out/bin` and `out/linux` | Inactive or hidden command, missing entry point, nested module, wrong peer or embedded credential |
| Editable HTTP logic | A single Standalone logic edit runs `TestHTTPOperation` and the process checks | Wrong operation result, removed test, skipped assertion or an unrelated pass |
| [Contracts](compatibility/README.md) | Regeneration changes only the derived files. Buf checks RPC and event compatibility. The running services exercise the wire behavior. | Missing plugin, stale binding, missing operation, broken schema or lost retained reader |
| [Data](data.md) | Notes uses the configured database roles, migration history and Valkey policies through real processes and images | Application DDL, invalid login, replaced migration, missing probe or successful ping with no usable query |
| [Messaging](messaging.md) | The named cases exercise PostgreSQL, River and JetStream with real delivery and recovery | Skipped case, unavailable infrastructure, duplicate effect, lost durable work or changed retained payload |
| [Images](../deploy/README.md) | Compare the actual executable, image identity, probes and shutdown outcome with the plan | Wrong role, replaced binary, missing CA, failed drain, killed worker or orphaned test resources |
| [Security](../SECURITY.md) | Check scanner versions, inventory, database age and accepted risk | Missing or stale database, unparsed result, hidden finding, stale exception or sensitive material in history or evidence |

## Reproduce a failure

Run vet and lint directly on the [handwritten Notes fixture](adoption/testdata/notes/services/notes/). The [PR selector](../dev/pr_gate.py) lints changed untagged Notes packages with `data` and untagged Messaging packages with `messaging`. It honors declared tags, including `smoke` for probe lint and Linux package checks. To reproduce the [source checks](../dev/ci.sh) for Notes without starting PostgreSQL or Valkey, run these commands from the repository root.

```sh
notes=./tests/adoption/testdata/notes/services/notes/...
go vet -tags data "$notes"
golangci-lint run --timeout=6m --build-tags=data "$notes"
go vet -tags smoke "$notes"
golangci-lint run --timeout=6m --build-tags=smoke "$notes"
```

Compare `python3 -IB dev/pr_gate.py plan BASE_SHA` with `just verify-change BASE_SHA`. For an uncommitted edit use `python3 -IB dev/pr_gate.py plan --allow-dirty BASE_SHA` and `just pr-fast BASE_SHA`. The latter includes untracked files. Commit before evaluating history or publishing a verification result.

* Edit the Standalone multiplier to produce 15 for input 5. Require the handler assertion to show expected 10 and actual 15. Restore the operation and observe the named pass plus the separate count of packages without tests. Remove or skip the assertion while leaving another passing test. The gate must fail. Update [the service requirements](../dev/policy/service-tests.json) when deliberately replacing an example.
* Pair a logic edit, a deleted test, an edited contract, an image input, a migration, a policy change and an unknown file individually with README. The extra document must preserve the checks, Go scope and image targets. A README alone requires secrets and links. Break an inbound link or a fragment and require the documentation check to fail.
* Remove a binding, edit a schema and test a missing required plugin on an isolated copy. Check `just generate` twice, compare the tree and confirm editable code and migrations are unchanged. [The binding tests](compatibility/test_bindings.py) also challenge partial updates and unfinished operations.
* Request a Rates image change and observe Quotes in the same plan. A shared Dockerfile change selects all images. Try a mismatched client port, UID zero, a missing CA bundle or an invalid worker role. Check builder, local tags and container cleanup after interruption.
* Change a probe alone and with a workflow edit. Service probes and shared helpers must participate in both native and static Linux amd64 smoke builds. The host driver runs on the host. A file guarded by `smoke && cgo` must fail the static check. Use separate tags to catch a defect in a file guarded by `smoke && !foundation`.
* Run `GOPRIVATE=module-marker.invalid GONOPROXY=route-marker.invalid just verify-images` from a clean checkout after the audit tools are installed. Check for host settings and cache paths in each native Syft inventory. Confirm Grype consumes the saved inventory and compare the manifest with the SPDX package set.

Use `just verify-source BASE_SHA` for source and contracts, `just smoke SERVICE/COMMAND` to debug one local process group, and `just pr BASE_SHA` for the complete check. Use `just audit-tools` before separate security or verified image checks. Each driver invocation starts a new report. On abrupt interruption, confirm that no active process owns `out/.checking` before removing this empty directory. Review [container recovery](../deploy/README.md#recovery) before restarting on a persistent host. Prior reports move under `out/previous.*`.

## Evidence boundaries

[The gate tests](verification/test_pr_gate.py) run real Go cases, including no-test packages, skips, failed assertions and unrelated passes. They verify reverse importers, tagged packages, image selection and first-parent bisection. [The profile tests](verification/test_profiles.py) compare committed and dirty Git diffs, PR and merge-group events, replacement refs and manual dispatch. Local event fixtures cannot establish hosted runner or branch-protection behavior.

The full source stage runs ordinary and instrumented process suites separately. Reproduce with `go test -mod=readonly -count=1 -tags foundation ./tests/contract ./tests/adoption/testdata/messaging/clients/services/calculations/...`, then prefix the command with `GOFLAGS=-race`. Both runs must finish every [required process case](../dev/policy/contract-tests.txt). The full report records the instrumented suite. The live Quotes and Rates outage sequence releases and reclaims the Rates port before independent scenarios can overlap. Use `-parallel=1` to investigate interference.

[Smoke event checks](verification/test_smoke.py) require a nested probe per selected command. Missing and duplicate runs fail even if the group passes or Go adds a suffix to the second name. This tests event handling. The image tests establish runtime behavior. The [Messaging image tests](integration/messaging_images_test.go) build Catalog, Orders, the Orders relay, Audit and reconciliation from explicit source. Check the observed database effects, broker interruption and cleanup alongside each runtime record.

[Data policy controls](integration/policy_test.go) and [Messaging controls](compatibility/test_checks.py) require actual named cases. The latter runs each shard and the combined command on a disposable Go module. It also checks missing, skipped, misplaced and stale results against the report reader. In a full run compare the recorded tests and packages in `out/reports/checks.json` with [Data](../dev/policy/data-tests.txt) and [Messaging](../dev/policy/messaging-tests.txt). Check the tested commit, tree, base, run, attempt and plan together. A partial run cannot complete an earlier report.

Review the [backend handoff](../docs/operations/release.md) for each selected target. Match the executable, manifest, probe identity, database role and applicable migration inputs. A status on a merge commit covers that tree. Main runs again after squash. Emulated Linux images provide local evidence only. Native Linux, hosted branch protection, production credentials, live provider recovery and deployment each require separate verification.
