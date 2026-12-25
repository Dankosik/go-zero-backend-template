# ADR 007 — Backend handoff and product releases

## Decision

The backend repository delivers runnable code, buildable artifacts, and the operating contract; a separate infrastructure repository provisions, deploys, and operates the environment. Each adopting product decides release safety and owns packaging, inventories, provenance, vulnerability scans, distribution, and shipped-byte checks.

## What crosses the boundary

| Backend supplies | Infrastructure owner supplies |
| --- | --- |
| Build inputs, tested image identity, listener/health contracts, shutdown behavior | Registry, network, rollout, scaling, process supervision |
| Settings, trust inputs, roles/grants, migrations, verification queries | Provisioned stores, identities, secrets, certificates, backups |
| Stream, consumer, and retention requirements for selected workloads | Broker operation, capacity, replication, storage policy |
| Signals, application dashboards, alert rules, recovery instructions | Monitoring systems, routing, escalation, operational response |

[Verify each image group](../operations/release.md) with peers and DB siblings, keeping executable identity, config, migration inputs, notices, and source per artifact. Test shared changes against callers and run full repo checks for common runtime and examples. Adopters [own their source](003-distribution.md) and [image smoke](010-build.md) tests representative commands only, so products have no template release window.

## Safe application changes

* **Expand first:** Deploy compatible readers—including worker leaders and recovery commands handling pending jobs—before emitting new data across overlapping versions.
* **Test coexistence:** Exercise real coexisting versions; keep decoders while retries or restores can return older inputs.
* **Rollback vs. forward repair:** Roll back only to a binary that reads current state; otherwise pause affected writes and repair forward. Reconcile uncertain external effects before retrying.

Examples cover ordinary failures; specific recovery times, multi-region failover, or convergence after independent restores require product-owned design and evidence.

## Evidence

Verify backend scope against the [test plan](../../tests/README.md); backend checks prove only observed behavior, leaving IdP, mail transport, environment, trust, config, and recovery to the infrastructure owner. The [Messaging release decision](../../tests/messaging-release.md) governs its profile.
