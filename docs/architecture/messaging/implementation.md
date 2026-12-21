# Messaging dependencies and open decisions

[Messaging guide](README.md) · [Verification and release](verification.md) · [Failure matrix](failures.md)

The [decision record](review.md) explains the design. See the [qualification record](qualification.md) for historical evidence and [deployment approval](../../../tests/messaging-release.md) for open requirements.

## Dependencies

Each row names the checks to make before enabling a writer or process. A service can use local jobs without the broker or subscribe without running River. The [command boundaries](product.md#check-the-command-boundary) keep those choices independent.

| Change | Prerequisite and decisive evidence | Safe stopping point |
| --- | --- | --- |
| [Contract and roles](ownership.md) | Map the request key through ACK. Provision separate Orders application and worker logins, plus worker-only Audit. Reject missing roles, wrong targets and inherited rights | Keep the existing application path while withholding new worker credentials |
| [Migrations and grants](postgres.md) | Admit history before River DDL. Resume a populated database after session loss. Check the actual grants for InsertTx and maintenance | Preserve applied SQL and repair with a later migration |
| [Local jobs](jobs.md) | Start with PostgreSQL alone. Exercise deadline extension, cancellation, leader turnover and loss of a final claimant | Stop new admissions and drain with compatible workers |
| [Wire format](contracts.md) | Regenerate typed bindings and compare existing bytes, timestamp spellings and headers. Reject incompatible changes | Revert unpublished changes. Keep readers while retained work can return |
| [JetStream access](delivery.md#deployment-owned-stream-and-access) | Verify the actual stream, pull limits, reply prefixes and authorization failures independently of the producer | Stop send and receive while preserving history |
| [Draft and relay](draft.md) | Combine local jobs and the wire contract. Enqueue with the winning draft, replay without Catalog and retry the original publication after a lost PubAck | Stop the writer and keep decoders and existing jobs. Pause the relay only within storage limits |
| [Inbox](delivery.md) | With a worker login, event reader and durable subscription, commit one local effect before ACK. Preserve invalid deliveries before Term | Stop pulling and retain the ledger and source history |
| [Follow-up and recovery](recovery.md) | Where required, commit a continuation with the effect. Capture a missing last delivery independently of advisories. Reconcile redrive and publication attempts | Suspend automated repair, keep evidence and investigate ambiguous results |
| [Process checks](verification.md#b-repository-ci) | Exercise failure boundaries across independent processes. Check pressure, drain, credentials, roles and durable outcomes | Withhold affected artifacts on missing evidence |
| [Retained work and release](verification.md#six-adr-005-release-gates) | Run current readers against stored work. The product owner verifies the actual predecessor, rollout, source access, failure domains and recovery targets | Hold promotion. Roll back only to a compatible binary. Fence incompatible writers and repair forward |

## Open decisions and triggers

| Question | Initial direction | Revisit when |
| --- | --- | --- |
| Strict per-entity order? | Independent delivery with explicit gaps | A real subscriber cannot reconstruct a safe order |
| Event history length? | Measured finite horizon and recovery margins | Product load and SLO are known |
| HTTP replay window? | No automatic expiry in the disposable fixture | Before promising production retention and deletion |
| Permanent archive? | Retained completed River jobs | Recovery or audit exceeds safe retention |
| Worker isolation? | Separate queues and bounded concurrency | Contention or different availability targets are measured |
| Is the app's UPDATE(kind) authority acceptable? | Prove effective grants | Trust policy forbids modifying existing obligations |
| Retained scan cost? | Full repeated pass on modest history | Measured scan threatens capture deadlines |
| Production RPO and RTO? | Owner-supplied parameters | Before selecting replication, sync and backup policy |
| Access model? | Distinct runtime, provisioning and repair permissions | Before deployment to a concrete identity plane |
| Temporal? | Defer | Long coordinated workflows require a durable workflow owner |

Defer full shop and compensation logic, a generic saga orchestrator, Kafka and CDC, schema registry, event sourcing, production job dashboards, mandatory monitoring servers, multi-region coordination and automatic queue scaling. Reopen for actual requirements. See the [alternative comparison](README.md#alternatives-and-reversal-conditions). Carry [the Inventory and compensation scenarios](review.md#stage-5-handoff) to the shop owner.
