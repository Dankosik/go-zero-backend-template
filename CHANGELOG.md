# Changelog

## Unreleased

### Messaging

* Select request idempotency, durable local jobs, transactional publication and independent subscriptions. Use `add-worker` for additional commands and the [component preview](dev/component.md) to review an upgrade after editing a product.
* Declare database logins per owner. The migration release admits River on the same protected session as Goose. Provision worker credentials separately and retain applied history across rollback.
* Run [Messaging checks](tests/messaging.md) to exercise interruption, duplicate delivery, repair and restore. Review the [release decision](tests/messaging-release.md) before promotion.

### Data

* Select `--postgres` and `--cache` independently on a new export. Each command declares only the connections it uses. Existing projects keep their editable code and adopt changes through review.
* Run PostgreSQL migrations separately with restricted logins and a checked source history. Package service SQL, a verification query and the scanned Linux executable with a matching image. Never run automatic Down on application data.
* Exercise authorized edits and replay, populated upgrades, optional Valkey reads, credential replacement and shutdown against [disposable stores](tests/data.md). The reference operations remain test inputs. A rehearsal gives no production rollback approval.

### Repository

* Verify mounted settings with local image IDs. Share one focused builder with the generated worker, prepare scans during builds and reuse protected main layers on image PRs. Keep independent installation and release verification separate.

* Combine PR checks for service, schema, generator, dependency and image changes. Verify new Go files are active. Add timed verification, protected build cache seeding and parallel full verification with a same-attempt product receipt.

* Switched image batches to Buildx Bake with per-command OCI output. Keep the driver, HCL, workflow and evidence verifier together when updating an existing checkout. New products retain service generation and CLI tests, while project creation and distribution tests stay in the template.
* Select docs, service or full checks in one PR job. Reproduce them with `just verify-change BASE_SHA`. Protect main and seed nightly verification with a successful manual full run before relying on scheduled coverage.

* Added command discovery, checked local and Linux builds, isolated non-root images and an offline candidate handoff.
* Added locked repository tools and read-only GitHub Actions for source, compatibility, product and image verification. Products receive their own workflows and editable probes. Existing checkouts need a reviewed update to pick up these files. No schema migration or automatic deployment is involved.

### Local foundation

* Added standalone REST, Quotes and Rates processes, loopback-only configuration and scoped go-zero middleware.
* Added pinned generators, product creation and local verification. Commit contract sources, service profiles and regenerated files together. No data migration is required.

### Design

* Recorded the go-zero foundation, module boundaries and the separation between a clean product and the reference shop.
* Specified transactional publication, consumer deduplication, replay, operational recovery and verification scenarios.
* Defined the planned repository layout, developer workflow and [MVP roadmap](docs/roadmap.md).
* Selected the [first-release stack](docs/technology.md) and recorded contract, delivery, monitoring, release and cache decisions in ADRs 004–008.

No runtime capability has been released. Future entries should identify affected adopters, required migrations, upgrade steps and rollback constraints.
