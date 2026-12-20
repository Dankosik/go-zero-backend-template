# Working on the template

## Product principles

**Production first, agent-assisted development.** Start with a real user action and the server behavior it requires. Measure success by how quickly someone can use the deployed product.

AI agents can wire packages and edit configuration. Solve recurring engineering problems once in tested, reusable server components. Keep business decisions in each service and useful patterns available to other products.

Exercise the same server code in development and production. Add a CLI, generator or abstraction only for a demonstrated benefit over direct integration with existing tools. A test fixture is never the product deliverable.

Read the [product vision](docs/vision.md) when explaining the project or deciding its scope or architecture. Use plain terms in the user’s language. Distinguish what users can do today from what is planned.

## Repository rules

* Keep only lasting, repository-wide guidance here. Put milestones in the [roadmap](docs/roadmap.md) and procedures in their owning guides.
* Write project materials in English. Verify claims against the implementation and report what was actually checked.
* Keep primary `main` read-only for development. Use an isolated checkout per writer. Follow the [branch workflow](docs/development/contributing.md#branches-and-parallel-agents) for parallel work and integration. Publish and merge only when authorized.
* Preserve independent service releases and data ownership. Keep generated products free of reference shop dependencies and synthetic identities.
* Follow the [implementation and verification rules](docs/development/contributing.md#implementation-and-verification) when changing a module.
