# Working on the template

## Product principles

**Solve common microservice problems once so teams can launch products faster.** Build a toolkit of tested, ready-to-use reference implementations. Keep useful patterns available even when individual products omit them.

Developers should be able to select a capability, configure it and write business logic. Share implementations and generate service-specific wiring. A simplification fails if each service must rebuild the same infrastructure.

Read the [product vision](docs/vision.md) when explaining the project or deciding its scope or architecture. Use plain terms in the user’s language. Show what a developer can build, what the toolkit handles, what they still own and what remains planned.

## Repository rules

* Keep only lasting, repository-wide guidance here. Put milestones in the [roadmap](docs/roadmap.md) and procedures in their owning guides.
* Write project materials in English. Verify claims against the implementation and report what was actually checked.
* Keep primary `main` read-only for development. Use an isolated checkout per writer. Follow the [branch workflow](docs/development/contributing.md#branches-and-parallel-agents) for parallel work and integration. Publish and merge only when authorized.
* Preserve independent service releases and data ownership. Keep generated products free of reference shop dependencies and synthetic identities.
* Follow the [implementation and verification rules](docs/development/contributing.md#implementation-and-verification) when changing a module.
