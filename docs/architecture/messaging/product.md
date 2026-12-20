# Product integration and file ownership

[Stage 4 guide](README.md) · [Capability catalog](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/internal/platform/README.md) · [Generator policy](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/dev/README.md) · [Adoption checks](verification.md)

## Choose only the required processes

The [exporter](../../../dev/generator/project.go) selects components for a new product. The [product guide](../../../dev/templates/product.md#add-a-durable-command) covers the editable scaffolds. The [product matrix](../../../tests/adoption/messaging_products_test.go) checks the selected distribution, command graph, building and regeneration. The reference fixture exercises application behavior separately.

| Selection | PostgreSQL | River | JetStream | Purpose |
| --- | --- | --- | --- | --- |
| None | No | No | No | Stateless API or disposable poll |
| `--postgres` | Yes | No | No | Service-owned storage |
| `--jobs` | Yes | Yes | No | Local durable tasks |
| `--outbox` | Yes | Yes | Relay only | Transactional publication |
| `--inbox` | Yes | No | Yes | Independent subscription |
| `--inbox --jobs` | Yes | Yes | Yes | Subscription and delayed local work |
| `--inbox --outbox` | Yes | Yes | Yes | Local effect and required follow-up publication |

Select `--idempotency` for endpoints promising saved outcomes. It requires PostgreSQL. Orders requires this behavior. An event emitted by an internal transition need not have an HTTP key. Cache selection remains independent. Resolve the union of required assets at export, then enforce the narrower dependency set of each command.

```mermaid
flowchart TD
    API[Standalone API]
    Tick[Periodic worker]
    ID[Request idempotency] --> PG[PostgreSQL]
    Jobs[Durable jobs] --> PG
    Jobs --> River[River]
    Out[Outbox] --> Jobs
    Out --> Relay[Relay]
    Relay --> JS[JetStream]
    In[Inbox] --> PG
    In --> JS
    Follow[Inbox with mandatory publication] --> In
    Follow --> Out
```

## Developer walkthrough

From the template checkout, select the components. Install the product's pinned generation tools following the [product guide](../../../dev/templates/product.md) before adding services.

```sh
just new-project example.org/acme ../acme --outbox --inbox --idempotency
cd ../acme
just add-service solo api
just add-service records api --outbox --idempotency
just add-service history worker --inbox
```

The `--outbox` selection on a new API includes its dedicated worker. For an existing service whose product already has the required assets, `just add-worker records poll` adds a ticker. Select `--inbox` to add a durable consumer and bounded reconciliation command instead. Review the mode, queues, roles, configuration, SQL and smoke cases. A repeated equivalent selection preserves existing wiring. Unavailable assets require [component installation](#add-a-component-to-an-edited-product) first.

The author defines a Records event, request equality, authorization, service SQL and saved result. Insert the job inside the winning transaction. Implement History's local effect, configure subject, stream, durable and limits, provision the isolated resources and run the verified migrations. The initial operation is still a calculation. The job, authorization, local effect and durable probes return errors until implemented. Start each command separately after replacing those placeholders.

```sh
just run solo
just run records
just run records/records-worker
just run history
```

Stop the broker, accept a request, restore it, then repeat a delivery. Check the original result, event bytes and one History effect. Stop all stores and exercise Solo independently.

A second example needs only a database. Define the job kind, stable operation, due time, authoritative effect and cancellation policy. Migrate the database, schedule work, terminate the worker and restart after the deadline.

```sh
just new-project example.org/tasks ../tasks --jobs
cd ../tasks
just add-service reminders worker --jobs
```

A product can also use an API as primary and a second command for job execution. It needs no broker assets in this example.

## Target layout

The paths illustrate responsibilities. Start Orders, Catalog and Audit in an isolated adoption fixture like Notes. Full shop implementations belong to Stage 5. A product contains its own contracts and services exclusively.

```text
api/events/orders/events/v1/order_drafted.proto
internal/gen/events/orders/v1/order_drafted.pb.go
internal/platform/
    postgres/       pool.go
    jobs/           client.go, enqueue/client.go
    jetstream/      client.go, delivery.go
    event/          event.go, header.go, trace.go
    outbox/         publication.go, repair/repair.go
    outbox/relay/   worker.go
    inbox/          inbox.go, process.go, subscriber.go, quarantine.go, reconcile/, redrive/
    idempotency/    key.go, schema.sql
services/orders/
    cmd/orders/main.go
    cmd/orders-worker/main.go
    etc/orders.yaml
    etc/orders-worker.yaml
    internal/{config,handler,logic,repository,clients,svc,events,workers}/
    migrations/
    smoke/{orders,orders-worker}/
    service.profile
    verify.sql
services/audit/
    cmd/audit/main.go
    cmd/audit-reconcile/main.go
    etc/audit.yaml
    etc/audit-reconcile.yaml
    internal/{config,consumer,repository,svc}/
    migrations/
    smoke/{audit,audit-reconcile}/
    service.profile
    verify.sql
dev/{generator,internal/profile,internal/probe,migrate,templates}/
dev/policy/messaging-tests.txt
dev/messaging.just
dev/migrate/river.go                         selected with River only
deploy/postgres.sql
deploy/nats/
tests/{adoption,contract,integration,e2e,resilience,compatibility}/
tests/compatibility/{events,jobs}/
tests/adoption/testdata/messaging/
```

Keep separate Go packages for enqueue and network relay. Sharing a package with NATS imports pulls it into the API's transitive graph even if runtime configuration disables the worker. Apply the same rule to configuration and assembly. For example keep API wiring in `internal/svc/servicecontext.go` and worker wiring in `internal/workers/context.go`. Reuse local event builders and business rules without importing a peer's private packages.

| Owner | Owns |
| --- | --- |
| Service | Eligibility, transactions, SQL, input equality, business invariants, events, legal transitions, recipient policy and external reconciliation |
| Platform PostgreSQL and jobs | Verified role constructors, supported client wiring, lifecycle, retention, validation and shared limits |
| Platform Outbox and relay | Typed immutable envelope, enqueue on the supplied pgx.Tx and checked delivery of retained bytes |
| Platform JetStream | Connection policy, wire headers, transport confirmations and bounded pull |
| Platform Inbox | Reusable receipt, duplicate comparison, quarantine and recovery mechanics. The service supplies the effect |
| Generator | Selected files and dependencies, reproducible bindings, initial wiring and conflict-safe changes |
| Infrastructure | Databases, roles, streams, consumers, TLS, limits and provisioning |
| Operator | Trust, admission, capacity, RPO/RTO, alert delivery, authorized repair and restore |

Use ordinary Go calls, pgx, River, nats.go and generated types. Extract only repeated mechanics that enforce a common invariant. Avoid a general MessageBus, queue abstraction, distributed transaction manager, domain registry, reflection-based handler wiring, centralized processing database or workflow configuration language.

## Check the command boundary

Classify workers as `ticker` or `durable`. Keep the existing IntervalMillis and tick probe for disposable workers. Durable workers declare the selected resources, bounded shutdown and an owner-supplied effect probe. The recovery command can run as a separately scheduled bounded worker with a completed-pass probe. Include the role and mode in inventory and verify the actual linked packages and the mounted configuration.

| Target | Dependency checks |
| --- | --- |
| Solo | No application import of unselected PostgreSQL, River or NATS plumbing, even in a mixed module |
| Producer API | Only transactional enqueue. Exclude nats.go, relay and worker startup wiring. Allow the shared River client library |
| Local jobs only | No NATS imports, credentials or server |
| Plain Inbox and reconciliation | No River dependency unless a mandatory continuation selects it |
| All serving commands | Exclude rivermigrate and migration executables. The release tool owns DDL and credentials |

Install the migration integration only for products selecting River. Enable it per owner in the approved schema package. Keep worker grants selectable independently so a plain subscriber can run without River. Retain the current PostgreSQL-only bootstrap. An additional River schema asset would require a [separate decision](review.md#deferred-until-there-is-evidence). Include optional recipes only with their assets. Check direct and transitive application imports and per-binary notices independently of module-wide dependency presence.

## Generation and CI touchpoints

| Owning source | Responsibility |
| --- | --- |
| [Exporter](../../../dev/generator/project.go) and [components](../../../dev/internal/profile/assets.go) | Resolve explicit and implied selections, stage committed regular files, reconcile the Go module and write versioned provenance. Validate file presence and the provenance digest before generation or command discovery. |
| [Service profile](../../../dev/internal/profile/profile.go) and [scaffolds](../../../dev/generator/workers.go) | Preserve the primary kind, peer and selected features. Preview an additional worker with `just add-worker NAME COMMAND --preview` and the desired options. The owner policy names database roles and whether to install River. |
| [Discovery](../../../dev/repo/discover.go), [configuration](../../../dev/repo/data.go) and [package graph](../../../dev/repo/packages.go) | Compare installed assets, per-command YAML and transitive imports for native and Linux builds. Inspect `just list-targets --json` for each role, mode, database, broker and job dependency. |
| [Renderer](../../../dev/generator/render.go), [Buf inputs](../../../buf.yaml) and [event mapping](../../../dev/templates/buf.events.yaml.tmpl) | Stage RPC and event outputs together for each producer. Run the cleaning RPC step before adding event bindings. The committed profile records the generated hashes. |
| [Contract checks](../../../dev/contracts.py) | Compare source ownership, Protobuf modules and retained event and job evidence across base and tested revisions. |
| [Runtime probe](../../../dev/internal/probe/runtime_test.go) and [database provisioning](../../../dev/internal/probe/data_test.go) | Require two ticks for disposable workers. Durable workers need real resources, the right role, observed effects and termination. |
| [Evidence verifier](../../../dev/evidence.py) | Require command-specific checks and bind the actual migration package and release evidence. |
| [CI planner](../../../dev/verify.py) and [driver](../../../dev/ci.sh) | Include the named messaging checks on affected inputs. Cover [fixture-only SQL and mixed changes](verification.md#b-repository-ci) alongside the existing Data checks. |

Regenerate wire bindings and owned transport files from their sources. Seed main, ServiceContext, handlers, config, YAML and business tests once. Preserve edits to those files. Create Inbox and grant migrations once with append-only numbering. The service author writes event semantics, handlers, verification queries and business assertions. Include infrastructure templates, diagnostics, recovery instructions, grants and removal with each selection.

## Add a component to an edited product

Start from the approved starter checkout and follow the [component installation and return guide](../../../dev/component.md). Commit edits in the product before preview.

```sh
python3 -IB dev/component.py preview ../acme records outbox "$approved" ../records-plan
```

Review the staged product, required dependencies, roles, secrets, migrations, commands and operational checks. Explicit application requires the reviewed plan digest. The exported product omits the exporter. A running product retains no dependency on that source.

1. Read `source_commit`, `.foundation.json` and `.foundation-files.json`. Recover the exact prior starter inputs. A file hash alone cannot reconstruct a three-way merge.
2. Stage the selected successor in isolation and compare baseline, edited product and proposed output. Validate paths and symlinks before publication.
3. Preserve editable files, user dependencies, tests, configuration and SQL history. Prepare a reviewable patch for the safe changes. Refuse ambiguous ownership, stale inputs or conflicts without modifying the original.
4. Verify generated outputs, dependency closure and rollback in the staged product. Apply the reviewed patch and advance provenance only with a complete successful change. Repeating the same selection should produce an empty change.
5. Keep prior inputs and a return patch. Follow the adjacent starter window of [ADR 007](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/007-release.md). General upgrades remain Stage 7.

To remove a component first stop producing obligations, resolve jobs and quarantine, and close supported replay and restore windows. Then remove commands, credentials and dependencies. Keep applied migration history.

## Local infrastructure and clean export

Minimal starts the service alone. Data keeps existing PostgreSQL and cache options. Jobs adds PostgreSQL. Publication adds the separately started relay and JetStream. Consumption adds the recipient's own database. The complete fixture runs two owner databases, independent API, peer, relay and consumer processes, and controlled interruption points. Replication qualification adds multiple NATS processes.

The [owner smoke check](../../../dev/internal/probe/owner_test.go) provisions each database once and mounts distinct app and worker credentials. Validate both commands against the same approved schema revision and keep independent image and probe evidence. Prove an Audit database with only its declared worker and migrator, and reject swapped role credentials. See [the durable probe contract](../../../deploy/README.md#durable-workers).

Use pinned images, temporary credentials, distinct roles and the existing private loopback network policy. Keep strict PostgreSQL TLS and target checks. Define credentials by command outside images. A product retains only selected assets and its own module, tools, checks and provenance. Exclude source-template imports, test fixtures, shop schemas, buyers, seed data, synthetic identities and simulator tasks. Test plain Go build and ordinary tests without running stores or Docker. Preserve the [four Stage 3 compositions](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/tests/data.md#product-matrix) and exercise Solo inside the mixed product.
