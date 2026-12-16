# Changelog

## Unreleased

### Local foundation

* Added standalone REST, Quotes and Rates processes, loopback-only configuration and scoped go-zero middleware.
* Added pinned generators, product creation and local verification. Commit contract sources, service profiles and regenerated files together. No data migration is required.

### Design

* Recorded the go-zero foundation, module boundaries and the separation between a clean product and the reference shop.
* Specified transactional publication, consumer deduplication, replay, operational recovery and verification scenarios.
* Defined the planned repository layout, developer workflow and [MVP roadmap](docs/roadmap.md).

No runtime capability has been released. Future entries should identify affected adopters, required migrations, upgrade steps and rollback constraints.
