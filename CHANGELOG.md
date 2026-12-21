# Changelog

## Unreleased

### Source ownership

* Take [selected source](docs/development/README.md#use-a-pattern-in-a-product) into an independent module. The custom project generator, installer, export metadata and update protocol have been removed. Port relevant fixes with their regression tests. Keep product credentials, policy and applied SQL under their existing owners.
* Regenerate only [contract-derived files](dev/README.md#file-ownership). Service authors own entry points, dependency wiring, handler behavior, operation tests and smoke probes.

### Services and data

* Exercise Standalone REST and the Quotes and Rates pair with loopback-only configuration, cancellation, peer interruption, recovery and drain.
* Use PostgreSQL and Valkey independently. Exercise authorized edits and replay, populated upgrades, credential replacement and shutdown against [disposable stores](tests/data.md).
* Migrate PostgreSQL separately with restricted logins and a checked source history. The migrator admits River and Goose on one protected session. Preserve application data, grants and applied history across rollback.
* Run [Messaging checks](tests/messaging.md) for local work, publication, duplicate delivery, repair and recovery. Read the [release decision](tests/messaging-release.md) before considering promotion.

### Repository

* Discover commands from source and check their imports, runtime settings and roles. Combine [PR checks](.github/workflows/README.md) across the entire diff. Require named results for the selected behavior.
* Build isolated, non-root images with Buildx Bake and check the mounted settings and image identities. The [backend handoff](docs/operations/release.md) replaces offline candidate packaging. Infrastructure owners control deployment.

### Design

* Recorded the go-zero foundation, module boundaries and the separation between a clean product and the reference shop.
* Specified transactional publication, consumer deduplication, replay, operational recovery and verification scenarios.
* Defined the planned repository layout, developer workflow and [MVP roadmap](docs/roadmap.md).
* Selected the [first-release stack](docs/technology.md) and recorded contract, delivery, monitoring, release and cache decisions in ADRs 004–008.

No runtime capability has been released. Future entries should identify affected adopters, required migrations, upgrade steps and rollback constraints.
