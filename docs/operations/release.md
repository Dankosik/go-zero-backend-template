# Backend handoff and releases

[Operations overview](README.md) · [ADR 007](../decisions/007-release.md) · [Independent restore](restore.md)

The backend owner delivers tested source, immutable container build inputs, schema migration packages, operating contracts, and portable diagnostics. The infrastructure and release owners approve artifacts, provision dependencies, manage secrets and trust roots, and execute rollouts. Passing repository checks never authorizes production deployment on its own.

## Provenance and immutable identity

Authenticate every release package before promotion and halt on missing scope, failed verification, or digest mismatches:

* **Provenance:** Source revision, built executable target, toolchain versions, target platform, verification run evidence, and dependency/vulnerability audit results.
* **Immutable artifacts:** Deploy by verified platform-specific image digest—never mutable tags or unverified rebuilds. Keep configuration, secrets, and trust material external to container images, while versioned SQL migrations and schema verification checks travel embedded inside the immutable migrator binary.
* **Licensing and notices:** Inventory every linked module, base image layer, and operated component per release; retain required license notices and corresponding source access for covered components (such as MPL-2.0 modules).

## Schema and database releases

* **Separate out-of-band migrator:** Run migrations through a dedicated one-shot migrator binary with explicit migrator credentials—never run DDL from serving APIs or workers, and withhold runtime database access on fresh installations until initial migrations and postconditions pass.
* **Serialized append-only history:** Lint migration DDL statically in CI and execute embedded release migrations serially under one verified session holding the migration lock. Verify applied migration versions, filenames, and SQL checksums against persisted history before running any DDL, and preserve applied history immutably—append higher versions rather than editing history or running automatic down migrations.
* **Postconditions and interruption recovery:** Verify schema, privilege, and constraint postconditions on every release (including no-op runs). After an interrupted migration, confirm the prior session and lock are clear, verify ledger and catalog consistency before resuming an identical package, and inspect any interrupted concurrent index explicitly before dropping or rebuilding it.

Before upgrading an unmarked Payments database, have the release owner [declare the settlement mode](README.md#payments-settlement-mode). Fence older executors that can claim work without checking it. Inventory requires the event-producing profile, compatible maintenance leaders and a relay. Verify a reservation decision through the subscriber before reopening intake.

For local invitation mail, apply the resend migration and verify application and worker grants before exposing the extra operation. Keep readers for existing creation receipts and pending deliveries. A rollback must still let callers recover accepted sends and workers finish queued mail.

## Rollout, rollback, and forward repair

* **Expand-contract order:** Apply additive schema changes first, deploy compatible readers (including maintenance leaders and subscribers) next, enable new writers only after coexistence is verified, and contract old schemas or decoders only after rollback, backlog, quarantine, and restore windows close.
* **Rollback cutoff:** Rolling back to a prior binary digest and configuration is safe only while the predecessor can still read and process every stored field, receipt, job, and event written since upgrade. The first incompatible write closes the rollback window.
* **Forward repair:** Once rollback is unsafe, fence or pause affected writers, preserve all durable state and ledgers, and ship a verified forward corrective release. Never edit receipts or queue history manually to force compatibility.

## Deployment approval boundary

Before promoting to production, the deployment owner independently verifies:

* Live identity provider configuration, token profiles, key rotation, and authorization mappings.
* Real TLS/mTLS PKI chains, SAN coverage, ingress behavior, secret mounts, and rotation procedures.
* Provisioned database, cache, and broker capacity, replication, retention margins, backup/restore rehearsals (RPO/RTO), and alert routing.
* Container CPU/memory budgets, derived `GOMEMLIMIT` headroom, termination grace periods above process drain budgets, and cluster DNS/THP settings ([Go runtime and container resources](README.md#go-runtime-and-container-resources)).
* Compatibility with the actual running predecessor binary and real external providers.
