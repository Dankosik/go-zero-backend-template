# Add Messaging to an adopted product

Run [the component installer](component.py) from a trusted starter checkout. The product needs no permanent connection to the starter. Use one **approved starter release step** under [ADR 007](../docs/decisions/007-release.md) or install at the recorded release. General upgrades and migration of custom service architectures remain manual.

## Prepare a preview

1. Commit the product edits, including contracts, service profiles, module files and the complete migration history. Use a single writer. Stop generation and keep both repositories clean. Use ordinary directories without links, submodules or local module replacements.
2. Verify the product and starter as trusted build inputs. Obtain the approved full successor SHA independently. Check the product's recorded `source_commit` against your retained release record. Confirm the pair is supported and adjacent. The installer checks ancestry and reconstructs the prior export, but cannot confer release authority. It executes both generators and the product's own tests.
3. Keep the two starter commits available locally in the same repository. Install the [locked generation tools](README.md) for both releases. With Python 3.11+, Git and the pinned tools on PATH, run the following from the approved starter.

```sh
export PATH="$PWD/.tools/bin:$PATH"
python3 -IB dev/component.py preview ../acme records outbox "$approved" ../records-plan
```

For an existing API, `jobs`, `outbox` and `idempotency` merge the generated service wiring. Jobs adds `records-jobs` and Outbox adds `records-worker`. Review the shared [River registry and rollout order](templates/product.md#add-publication-to-an-existing-jobs-worker) before adding the second queue. Inbox uses `inbox` with an existing owner to add `records-inbox` and a bounded `records-reconcile`. The exporter resolves prerequisites, retaining independent cache selection. Review the installed selectors and dependency changes in the patch. A repeated selection on the same committed result yields an empty patch.

The installer recreates the previous starter, verifies both provenance files and compares the previous and proposed exports and scaffolds with the edited product. A missing input, overlapping edit, migration collision or incompatible dependency stops preview. Keep the checkout intact and reconcile the reported conflict in a separate reviewed change. Do not repair provenance by copying a newer hash.

Preview runs the generator check, command discovery, ordinary build and tests on a private clone. It rehearses the return patch and reapplies the install patch, comparing the Git tree to the verified result. Protect the new plan directory like the product. It contains source history, both generator inputs, the staged product and both patches. Keep the final printed SHA-256 digest with the review.

## Review and apply

```sh
cat ../records-plan/plan.json
git -C ../records-plan/product diff --cached
python3 -IB dev/component.py apply ../acme ../records-plan "$reviewed_digest"
git -C ../acme diff --cached
```

Apply stages exactly the reviewed patch against the same clean Git revision. A stale base or changed patch requires another preview. Commit after review. Keep the previous product commit and the plan through qualification.

Before deploying, complete the following work.

* Write the service's transaction and payload policy, authorize destinations and implement eligible jobs or subscriber effects. Fill in the durable smoke test with an observed effect and shutdown check. The generated placeholders deliberately fail until implemented.
* Review `postgres.json`, mount separate app, worker and migrator credentials and configure broker TLS and ACLs only on commands that need them. Provision a new database once per owner. For an existing app-only database, finish prior migrations before granting the new worker schema usage. Create only the missing worker login, grant USAGE on `app` and set its database search path to `app, pg_temp`. Keep CONNECT fenced until the new migration package and grants are verified. Do not rerun the fresh database bootstrap.
* Extend `verify.sql`. Package the immutable schema, install River first when selected and append Goose SQL in increasing order. Never edit an applied file.
* Regenerate twice and run `just check`, `just list-targets --json`, migration checks, the committed product's full CI and one image smoke per command. Check the intended digest and role of each image. Keep recovery readers available before activating new writers. Watch backlog age, failures, quarantine and reconciliation progress.

## Return before release

For a complete, uncommitted install **before any deployment or migration**, run the following.

```sh
python3 -IB dev/component.py return ../acme ../records-plan "$reviewed_digest"
```

The return operation requires the original HEAD and the complete reviewed index and refuses later edits to tracked files. Git can be interrupted during a multi-file application. Stop all writers, preserve the interrupted tree and recreate the exact committed inputs in a new directory.

```sh
git clone --no-hardlinks ../records-plan/product ../acme-recovered
git -C ../acme-recovered rev-parse HEAD
```

Compare HEAD with `base` in the plan. Review any later work separately. The recovered checkout can take the same install and return patches. Keep its remote pointed at your own repository before resuming development.

## Retire a deployed component

Use a new forward change after release. Stop producing obligations. Drain and reconcile all deliveries, resolve exhausted work and quarantine and close the replay and restore windows. Keep readers, jobs, credentials and recovery commands available until the owner verifies these conditions. Preserve every applied migration and the release history. Remove unused commands, secrets, probes and dependencies only when their last user is gone.

Before approving the removal, run the following against the committed candidate and a trusted, current report from the deployment owner.

```sh
python3 -IB dev/component.py check-removal ../acme records "$deployed" ../owner-report.json
```

The report names `owner`, `deployed` and `candidate` with full product commit SHAs. It must attest `writers_stopped`, `replay_closed` and `restore_closed` as JSON true. Supply integer counts for unresolved `jobs`, `deliveries` and `quarantine` from the fenced system. All must be zero. The check compares the committed SQL prefix byte for byte and validates the report against the owner and revisions. The operator owns the measurements, freshness, authorization and fencing. This command has no production access. Re-run the release checks and verify the remaining targets and grants. Keep the forward repair path if any old reader is incompatible.
