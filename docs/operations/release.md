# Release candidates

A candidate carries one `service/command` at one OCI index digest. Each service owner chooses compatible versions independently. Template releases have their own history.

## Prepare and inspect

Use a clean checkout with full history on an isolated Linux amd64 runner. Install the locked tools, run `just tools`, `just audit-tools` and `just doctor release`. The build and scans need public inputs. The transfer rehearsal uses two disposable loopback registries and a temporary signing key.

```sh
just list-targets --json
just candidate "$target" v1.2.3 "$base"
just verify-evidence "$PWD/out/candidate"
```

Choose the complete target ID from the plan. Supply the full commit ID of a distinct ancestor as the base. Versions use `vMAJOR.MINOR.PATCH` with decimal components and no leading zeros. On GitHub, dispatch the candidate workflow on main. Wait for the whole run, including the final secret check and artifact upload. A partially written directory or a failed job cannot supply a candidate.

The full run checks and rehearses every target in `out/reports`. Sealing copies the selected command's OCI layout, signature bundle, license notices, build records and inventories into a fresh sibling directory, `out/candidate`. Only this directory goes into the candidate archive. It also contains shared run evidence and four small records per other command, including peers — image identity, smoke results, security results and provenance. Those records let a receiver check the tested combination without distributing the other executables. Request a separate candidate to ship another command.

The existing `just verify-evidence DIR` uses Cosign on PATH or looks up an installed copy with mise. On a separate machine put trusted Python 3.11+ and Cosign 3.1.6 on PATH. From a separately trusted revision copy only `dev/evidence.py` and `build/evidence.schema.json`, preserving those paths. Run the following in that directory with the extracted candidate elsewhere.

```sh
python3 -IB dev/evidence.py verify "$CANDIDATE_DIR"
```

The verifier works offline without an application checkout, Just, mise or Docker. It never starts the images, runs a script from the package or pulls a tag. Use a private, read-only snapshot with no concurrent writer. If transporting an archive, have the receiver enforce size limits and reject duplicate entries, links, absolute paths and traversal **before** extraction. The directory check cannot reconstruct overwritten archive entries.

## What verification covers

* [The schema](../../build/evidence.schema.json) describes `release.json`. The verifier reconstructs the exact file from the request in `inputs.json`, the target plan, the run and its attachments. It recomputes `SHA256SUMS` over every regular file except that list. Unlisted files, links, duplicate JSON keys in inputs and malformed checksums fail. The directory budget is 100,000 files, 4 GiB total, 64 levels, 64 MiB per metadata file and 128 MiB per uncompressed layer.
* The selected `images/<service>/<command>/oci` layout contains an index **D**, its only executable manifest **M** for linux/amd64, config **C**, layers and a BuildKit attestation for M. The layout wrapper, local image ID and archive checksum have different meanings. Verification hashes the original bytes, checks the root filesystem and final `/app`, and compares the build revision, configuration, probe receipts and peer digests. The rehearsal compares the recorded context and public YAML against Git blobs at the tested commit.
* The image scan consumes a Syft inventory of M. Verification matches the selected inventory and SPDX digests to the security report and the provenance file to the attestation in D. The signed `rehearsal.json` binds the requested target and version, tested revision, attempt, plan, checks and all image identities. Sealing recomputes its `evidence` digest over all pre-rehearsal files. Offline verification recomputes `attachments` over the subset included in the archive and verifies the signed receipts for other commands. Rechecking omitted layers and inventories requires the retained full run.
* The rehearsal restores the retained layouts with Skopeo using `--all --preserve-digests`, copies by D to a second registry and reads back the graph. It signs each destination D and verifies its registry signature and saved bundle. It exercises a wrong key, substitution of M for D, a changed source commit and a conflicting entry in a disposable version journal. It deletes both registries and private keys, retaining the public key and bundles for offline checks.

**Trust is always `test-only`.** The isolated signing configuration has no external services. Verification has an empty service trust root and deliberately skips the transparency log for this key. Anyone can replace a self-contained package and its test key. A pass establishes internal consistency. It gives no production authority, security freshness guarantee, SLSA level or evidence of an earlier published release.

## Handoff and recovery

Review older native Syft inventories for local cache paths and private proxy rules before transfer. A successful signature check alone cannot establish that the metadata is safe to share. If private settings appear, withhold the archive, preserve it privately and produce a new candidate under a fresh version. Editing a signed file invalidates the transfer.

Use the trusted verifier and schema for the delivery. The receiver can also inspect pre-data template archives with their original signed check phases. Producing a new template candidate requires the current data suite and neutral inventory settings.

### PostgreSQL artifacts

The source gate builds a static Linux amd64 migration command and scans the executable. Check its recorded subject under `_tools/dev/migrate` in security.json. The direct Linux build, the packaged executable and this subject must agree. The verifier compares SHA-256 for each delivered notice under `notices/_tools/dev/migrate/`. These notices accompany a selected PostgreSQL command. Sealing a stateless sibling omits the migration payload and its notices.

The image record and smoke result must carry the same migration manifest digest. The image probe runs the packaged job in a separate process against fresh storage. It stops before execution if the manifest changed after packaging. The offline verifier rechecks the digest against the actual manifest and reconstructs its file inventory. Missing or inconsistent evidence blocks handoff. Preserve the last verified release, investigate the failed phase and repeat the entire check on a clean revision.

For a selected database command the `dev/migrations.py` tool builds a separate Linux amd64 executable from the tested tree. The candidate carries `images/S/C/migration` with that binary, its manifest, the owner's ordered SQL and one verification SELECT. The manifest binds S/C, the product commit, the application index digest, the command hash and all input hashes. The evidence verifier checks these against the plan, source comparison, Linux build and attachments. It checks the executable mode as well. A local Docker image ID, a manifest digest and an attested index are different identities.

Keep the trusted manifest digest with the approval record before running any code. Verify it and the executable externally. Reject a stale release even when its schema is identical. Serialize the entire rollout per database. In the verified, read-only migration directory run the following using the operator-provided environment for the migration login.

```sh
./migrate "$owner" --release "$revision" "$image_digest" "$manifest_digest"
```

Inspect the version journal in order, admitted input hashes, object definitions, current grants, both application versions and readiness before permitting new writes. The SQL advisory lock ends before this operator decision. A command exit alone cannot establish compatibility. Preserve earlier applied SQL, source records and the release manifest on failure. Never substitute freshly compiled bytes for the tested binary.

### Rollback and repair

* **Open transaction.** A failed ordinary migration rolls back its own changes. Earlier commits and the admission records remain. Inspect both ledgers and the catalog before retrying the same bytes. An uncertain connection outcome requires a new authoritative observation.
* **Compatible application.** Stop new writers and restore the previous digest and configuration while it can still read every stored field and outstanding receipt. The first incompatible write closes this window, even if an old column still exists.
* **Schema correction.** Prefer a later corrective migration for an already applied step. Never apply automatic Down. If a pending file itself needs replacement, stop rollout and require an operator-reviewed repair of the admitted plan. The runner refuses to silently substitute it.
* **Concurrent index.** Inspect the relation, definition, predicate, uniqueness, dependencies and indisvalid, indisready and indislive. An invalid unique index can still affect writes. An index without its version blocks the next run even when valid. If there are no dependent constraints or writers and rebuild cost is approved, remove only that residue using DROP INDEX CONCURRENTLY, then retry the unchanged file. Otherwise preserve enforcement and obtain an owner repair plan. Never infer success from the name.
* **Lost state.** Fence writes, restore a backup and WAL to an isolated cluster, reconcile surviving obligations, keys, grants and subsequent writes, then authorize recovery. Invalidate previous cache namespaces. A fixture upgrade gives no recovery point or recovery time guarantee.

Before any external write, a release owner must independently authenticate the protected workflow, repository, tested commit, exact run and attempt, result, immutable artifact ID and archive hash. Use a separately trusted key or an approved issuer and exact signer identity. Bind the target, version, D and evidence hashes to the signed handoff. Recheck scanner freshness, exceptions, compatibility and builder policy. No external publisher, production credentials or deployment are included.

If a check fails or a transfer is interrupted, preserve the failed attempt for diagnosis. Start a fresh attempt and rerun all gates. Never splice in a previous report. Recover an existing candidate only from its full retained graph. A rebuild produces a new candidate.

For an authorized release, stage by digest and read back D, M, every child and all required external signatures and attestations. Check the destination journal before retrying. Resume only missing steps for the same verified release. Stop on any version conflict, unexpected digest or missing proof. Require immutable version records or an authoritative single writer. Deploy by digest.

Keep the current and previous signed graphs with configuration, evidence and trust material for the support window. The first-release fixture grants no rollback authority. Before rolling back, the operator verifies the previous digest, configuration, peer compatibility and retained data. If an old reader cannot safely handle current state, fence writes and repair forward.
