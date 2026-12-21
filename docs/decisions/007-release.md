# ADR 007 — Backend handoff and product releases

## Decision

The backend repository delivers runnable server code, buildable artifacts and the application’s operating contract. A separate infrastructure repository provisions resources, deploys the product and operates the environment. The adopting product decides when an artifact is safe to release.

A successful backend check establishes only the behavior it observed. Record separately what still depends on the selected identity provider, mail transport, deployment environment and recovery objectives.

## What crosses the boundary

| The backend supplies | The infrastructure owner supplies |
| --- | --- |
| Build inputs, tested image identity, listener and health contract, shutdown behavior | Registry, network, rollout, scaling and process supervision |
| Required settings, trust inputs, roles and grants, migrations and verification queries | Provisioned stores, identities, secrets, certificates and backups |
| Stream, consumer and retention requirements for selected workloads | Broker operation, capacity, replication and storage policy |
| Signals, application dashboards, alert rules and recovery instructions | Monitoring systems, routing, escalation and operational response |

[Verify the selected image group](../operations/release.md) with its peers and database siblings. Keep the executable identity, configuration, migration inputs, notices and corresponding source for each shipped artifact. Check shared changes against their callers. Use full repository verification to cover the common runtime and retained examples.

Adopters take source. No recipient requires a separately sealed starter archive or compatibility with earlier starter versions. Retire the transfer rehearsal, test keys and frozen starter binaries. The image driver still uses one loopback registry because scanners and probes must consume the exact executable manifest. Revisit transfer verification when a recipient and a trusted distribution channel exist.

## Safe application changes

Choose a rollout strategy from real readers, writers and state. A [source copy](003-distribution.md) has no dependency on a template release window.

* Where versions overlap, introduce compatible readers before emitting new data. Include worker leaders and recovery commands that can encounter outstanding jobs.
* Test the actual combinations that can coexist. Retain decoders while a product can still receive, retry or restore their inputs.
* Roll back only to a binary that can read the current state. Otherwise pause affected writes and repair forward. An uncertain external effect requires reconciliation before a retry that could duplicate it.

Keep ordinary operating failures in the reusable examples. A product that promises specific recovery times, multi-region failover or convergence after independent restores owns the additional design and evidence.

## Evidence

Verify the backend against the [test plan](../../tests/README.md) at the relevant scope. The infrastructure owner verifies the selected artifact, trust, configuration and recovery in its environment. The [Messaging release decision](../../tests/messaging-release.md) remains in force for the profile it covers. Rewriting this document does not approve any deployment.
