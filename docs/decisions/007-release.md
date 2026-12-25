# ADR 007 — Backend handoff and product releases

## Decision

The backend repository delivers runnable application source, buildable artifacts, wire contracts, schemas, and operating guidance; a separate infrastructure repository provisions, deploys, and operates the environment. Each adopting product owns release safety, packaging, dependency and license inventories, provenance, vulnerability scanning, and artifact verification.

## Boundary of ownership

| Backend supplies | Infrastructure owner supplies |
| --- | --- |
| Build inputs, container runtime contract, listener/health semantics, shutdown behavior | Registry, network, ingress, rollout, scaling, process supervision |
| Configuration schemas, trust requirements, roles/grants, migrations, verification queries | Provisioned databases, identities, secrets, certificates, backups |
| Stream, consumer, and retention requirements for selected workloads | Broker operation, replication, capacity, storage policy |
| Signals, portable dashboards, alert rules, recovery procedures | Monitoring stack, routing, escalation, on-call response |

## Safe application evolution

* **Expand first:** Deploy compatible readers—including maintenance leaders, subscribers, and recovery commands that may see older pending work—before enabling writers of new schemas or payload formats.
* **Test coexistence:** Keep decoders alive while retries, quarantines, rollback windows, or backup restores can reintroduce older data.
* **Rollback versus forward repair:** Roll back only to a binary that can still read and handle every written field, receipt, and pending job; once incompatible writes occur, pause affected writes and repair forward. Reconcile uncertain external effects before repeating them.

[Release handoff](../operations/release.md) · [Independent restore](../operations/restore.md)
