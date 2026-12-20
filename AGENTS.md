# Working on the template

## Product principles

**Help teams launch products faster by solving common microservice problems once.** Build a toolkit of tested, ready-to-use reference implementations. Keep useful patterns available even when individual products omit them.

Design from the service author's perspective. Developers should be able to select a capability, configure it and focus on business logic. The toolkit should handle the recurring work from local setup and testing through deployment, observability, recovery and upgrades.

Share implementations and generate service-specific wiring so fixes land in one place. Reject simplifications that force each service to rebuild the same infrastructure.

## Repository rules

* Keep this file limited to lasting rules that apply across the repository. Put milestones in the [roadmap](docs/roadmap.md) and task-specific instructions in their owning guides.
* Write project materials in English. Verify claims against the implementation and report what was actually checked.
* Keep primary `main` read-only for development. Use an isolated checkout per writer. Follow the [branch workflow](docs/development/contributing.md#branches-and-parallel-agents) for parallel work and integration. Publish and merge only when authorized.
* Preserve independent service releases and data ownership. Keep generated products free of reference shop dependencies and synthetic identities.
* Follow the [implementation and verification rules](docs/development/contributing.md#implementation-and-verification) when changing a module.
