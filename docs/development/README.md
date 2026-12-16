# Developer workflow

[Overview](../../README.md) · [Generator design](../../dev/README.md) · [Local dependencies](../../deploy/README.md)

**Proposed interface only.** No recipes are installed yet. These examples describe the acceptance scenarios for the future CLI. Run them only once the corresponding roadmap item is implemented.

## Start a product

```bash
just new-project github.com/company/marketplace ../marketplace
cd ../marketplace
just add-service catalog rpc --postgres --redis
just add-service orders api --postgres --rpc-client=catalog --outbox
just add-service inventory worker --postgres --inbox --outbox
just add-service notifications worker --postgres --inbox --jobs
```

The generated project should contain the selected module path, version record, pinned tools, local configuration, builds, tests, documentation and CI. It should have no shop-specific code. The names above describe independently created services. A service author still defines business contracts and operations.

## Implement a feature

1. Choose the owner of state and the public contract. Define the HTTP operation, RPC method or event schema.
2. Run the pinned generator. Read the file ownership summary. Implement the operation in the editable logic and service adapters.
3. Add a migration for a schema change. Define when to emit an event and how to handle retries.
4. Write a business test and a failure case. Use the existing transport and dependency checks.
5. Exercise the built service and its neighbors. Review the generated diff before submitting.

## Extend an existing service

```bash
just add-component catalog redis
just add-component orders outbox
```

These examples assume services that do not yet have the requested capability. Preview the changes first. Apply explicitly only after inspecting roles, configuration, migration order and conflicts. A repeated request must leave user code intact.

## Run locally

```bash
just up
just migrate
just run orders
just observe
```

Resolve the selected service's actual dependencies. The source template also offers a planned `just demo` for the whole reference shop. The clean product keeps only its own services. Monitoring is optional.

## Check a change

```bash
just check
just test
just integration
just e2e
just resilience
just pr "$BASE_SHA"
```

Set `BASE_SHA` to the full comparison commit before the final command. The [test plan](../../tests/README.md) defines the evidence each command must produce. The [CI design](../../.github/workflows/README.md) uses the same tasks.

## Upgrade a product

Record the source revision, generator version, options and product module path at creation. Reconstruct the old and new starter from trusted revisions. Compare both against a clean product checkout and present a reviewable three-way patch. Keep the product untouched on conflict. Review later services individually because their scaffolds may have changed.

Run the product's verification and compatibility checks before advancing its recorded revision. Keep a rollback commit and the old generator inputs until the new product version is validated. Runtime dependency updates and repository template upgrades have different review paths. See [ADR 003](../decisions/003-distribution.md).
