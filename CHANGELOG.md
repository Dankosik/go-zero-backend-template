# Changelog

Pre-release: no runtime capability has been released. Future entries must specify affected adopters, required migrations, upgrade steps and rollback constraints.

## Unreleased

### Source ownership

* Independent module adoption of [selected source](docs/development/README.md#use-a-pattern-in-a-product); custom generator, installer, export metadata and updater removed. Port fixes with regression tests; owners keep credentials, policy and applied SQL.
* Regenerate only [contract-derived files](dev/README.md#file-ownership); authors own entry points, wiring, handlers, operation tests and smoke probes.

### Services and data

* Standalone REST and Quotes/Rates RPC examples cover loopback config, cancellation, peer outage, recovery and drain.
* Independent PostgreSQL and Valkey with [disposable-store tests](tests/data.md) (authorized writes/replay, populated upgrades, credential rotation, shutdown).
* Separate PostgreSQL migrator (restricted logins, checked SQL history, shared River/Goose session); rollback preserves data, grants and history.
* [Messaging checks](tests/messaging.md) cover jobs, publication, redelivery, repair and recovery ([release decision](tests/messaging-release.md)).

### Repository

* Source-discovered commands with import, config and role checks; diff-wide [PR checks](.github/workflows/README.md) requiring named results.
* Non-root images from [`build/Dockerfile`](build/Dockerfile) (`TARGET`) with config/identity checks; [backend handoff](docs/operations/release.md) replaces offline packaging (infrastructure owns deployment).

### Design

* Documented go-zero foundation, module boundaries, clean product vs shop split, publication/deduplication/replay/recovery, layout, workflow, [MVP roadmap](docs/roadmap.md), [first-release stack](docs/technology.md) and ADRs 004–011.
