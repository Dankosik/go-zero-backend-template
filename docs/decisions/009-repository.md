# ADR 009 — Complete command inventory and isolated image verification

**Status — accepted, amended for source ownership.** Maintainers own repository checks and command discovery. Services own probes and operational contracts. This decision applies [source ownership](003-distribution.md) and [the backend handoff](007-release.md).

## Decision

Use the [same selector](../../dev/pr_gate.py) for a clean local change and for ready PRs. Verify the actual merge tree, including the base and head parents, and ignore local replacement objects. Collect requirements per path before combining them. A README must never remove an executable check. An empty comparison or an unrecognized input selects full ordinary Go race coverage. The [workflow guide](../../.github/workflows/README.md#profiles) owns the mapping from changed paths to checks.

A service owns its primary command and any additional workers. Identify each process by owner and command. Compare discovered entry points against active native and static Linux amd64 programs, including their module and command identity. Keep repository tools in a separate namespace. Only service processes receive runtime images.

Require the [named service cases](../../dev/policy/service-tests.json) in affected packages and the [process cases](../../dev/policy/contract-tests.txt) for changed service behavior. A package with no tests can finish with zero passes only if it has no required case. A skipped case, a missing terminal result or an unrelated pass cannot satisfy a named requirement. Move a requirement with its assertion when editing a service. Retain the independent HTTP check and container probe when changing the operation.

Keep ordinary, foundation, smoke, Data and Messaging builds separate. A file with negative build constraints can disappear when tags are combined. Check changed smoke probes for native and static Linux participation. Verify import boundaries including test imports. List fixture paths hidden from Go wildcards explicitly. The full source stage runs both ordinary and race-instrumented process tests with the same required cases.

[Main guard](../../.github/workflows/main-guard.yml) covers the merged range since its last successful run. [Main deep](../../.github/workflows/main-deep.yml) checks the selected infrastructure and images after merge and all suites on its daily schedule. Keep the Data and Messaging inventories independent. Partition Messaging by package, including every required case exactly once. Require both inventories in a full report. Keep ordinary Go tests independent of Docker.

A **full run** verifies the current repository on one runner. Exercise real application processes and their roles, SQL history, recovery controls and image probes. Bind each report to the tested tree, comparison base, plan, run and attempt. Reuse a completed commit-range scan only inside that invocation with matching inputs. Rescan mutable files. Keep backend verification separate from publication and deployment.

## Alternatives and consequences

A fixed list of binaries can drift. A bare Go wildcard omits inactive commands and packages under `testdata`. Check command discovery against executable source and recorded contracts. An explicit image selection includes required peers and the commands sharing the owner's PostgreSQL database. The PR selector also includes reverse consumers. Review removals against the base.

A local probe shares the executable's isolated network namespace. It uses mounted configuration, checks the business operation and observes termination. Only the probe container mounts the test executable. Keep service listeners off host ports. Require the complete [image checks](010-build.md) for executable identity, provenance, migration inputs, inventory and scans. Neutralize local cache paths and module routing in Syft and verify those settings before consuming the inventory.

[HTTP probes](../../internal/probe/request.go) send an explicit `*http.Request` through one bounded `http.Client`. Observe the original response and keep reaching the command through repeated failures and recovery. In go-zero 1.11.0, `httpc.DoRequest` uses the default client, which follows redirects. `httpc.NewServiceWithClient` adds a breaker that can suppress requests after 5xx responses. Retry only readiness polling during startup. Use `rest.NewServerless` for mounted route tests. On upgrade or rollback, preserve the editable [POST cases](../../internal/probe/http.go) and update direct `Send` callers with the shared probe.

The former [independent consumer experiment](https://github.com/Dankosik/go-zero-backend-template/actions/runs/49790837259) exercised distribution and installation. Products now select and maintain their own source. The repository checks the examples it ships. Each adopter verifies its own commands, contracts, deployment and recovery. No repository status proves another application's readiness.

A focused comparison can miss interactions until main. Inspect [the checked range](../../.github/workflows/README.md#merging-several-reviews) and reproduce failures on the exact revision. If a changed input loses coverage, restore its owning check and add a mixed-diff regression. Revert coupled workflow, selector, driver and evidence changes together. Rerun a complete check after recovery. Keep the [verification limits](../../tests/repository.md#evidence-boundaries) visible.
