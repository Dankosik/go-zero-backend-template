# Generation and tooling

[Proposed commands](../docs/development/README.md) · [Service layout](../docs/architecture/README.md) · [Upgrade model](../docs/decisions/003-distribution.md)

Use Just for developer tasks and mise for pinned tools. Compose [goctl API generation](https://go-zero.dev/reference/cli-guide/api/), [RPC generation](https://go-zero.dev/reference/cli-guide/rpc/) and [custom templates](https://go-zero.dev/reference/cli-guide/template/). Keep a small, reviewed template delta. Avoid a second API parser or scaffolding language.

## Responsibilities

| Planned path | Responsibility |
| --- | --- |
| `dev/templates` | Small goctl overrides and project assets needed for layout, trusted defaults and selected capabilities. |
| `dev/generator` | Resolve inputs, validate dependencies, stage output and present diffs. Use existing tools for protocol generation. |
| `dev/scripts` | Local orchestration that spans tools, such as disposable stacks, compatibility matrices and update previews. |
| `service.profile` in a service | Declare the service kind, selected components, peers and commands. Never store credentials here. |
| Root `justfile` and `mise.toml` | Expose stable commands and tool versions used by developers and CI. |

## File ownership

* **Regenerated.** Route registrations, transport types and shared bindings come from their source contracts. Never modify generated output by hand. CI reproduces them.
* **Scaffolded once.** Entrypoints, handlers, logic, service context and configuration can acquire product edits. Preserve them on regeneration. Check actual ownership against the pinned goctl release.
* **Service-owned.** Business rules, migrations, tests and external adapters always require deliberate product changes.
* **Template-owned.** Build files, workflows, scripts and standard module integration arrive as reviewable versioned changes. Never overwrite local changes silently.

## Compose a service

The primary kind is `api`, `rpc` or `worker`. Additional executable roles, such as an Outbox relay, are explicit. A peer client must not silently create a new server. Validate service names, prevent paths escaping the destination, resolve peer owners and reject missing requirements before touching the checkout.

| Option | Planned result |
| --- | --- |
| `--postgres` | Owned database settings, connection wiring, migration path, roles and integration fixture. |
| `--redis` | Optional client configuration, local Redis and failure checks. |
| `--rpc-client=catalog` | Typed peer connection, deadlines and shutdown. Depend on the contract only. |
| `--outbox` | PostgreSQL and River requirements, publication adapter, worker, broker setup, alerts and recovery tests. |
| `--inbox` | Consumer-owned PostgreSQL ledger, durable subscription, transaction coordination and replay checks. |
| `--jobs` | River schema owner, typed worker registration, resource limits and retry policy. |

Share prerequisites once per owner. Report implied dependencies in the preview. Require an explicit selection of database ownership before introducing a persistent store. A configuration cannot be called complete until its generated project builds, starts, tests and shuts down.

## Safe changes

Create a project in a temporary location and refuse to replace a destination. To add a component, render the previous and proposed profiles at the same template version. Apply their difference against the actual edited service only after checking the whole patch. On conflict, report the files and leave the checkout unchanged. Avoid rewriting migration history.

Preserve a plain Go build from committed generated files. No running generator, Docker daemon or tool installer should be needed to run a unit test. The [source recipe for previewing a component](https://github.com/Dankosik/go-backend-template/blob/062751a95e456bb9162ee07db9517a3b5539201c/dev/add-component.sh) illustrates the behavior to carry forward.
