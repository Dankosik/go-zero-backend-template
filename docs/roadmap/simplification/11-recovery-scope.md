# S11 — Keep recovery proportional to real obligations

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** Keep safe recovery for normal commercial failures. Remove template-only guarantees and their machinery when no retained consumer or reachable failure justifies them. Protect recorded work and irreversible external effects.

**Requires.** Begin the assessment independently using [the Messaging guide](../../architecture/messaging/README.md) and [the scope decision](../../vision.md#how-much-is-enough). Use [S05](05-data-and-cache.md)–[S07](07-event-delivery.md) for replacement controls before deleting overlapping recovery cases. Share the retained reader and operator obligations with [S12](12-backend-handoff.md).

## Decide and simplify by failure

- Trace a write through commit, publication, consumer commit, acknowledgement and any external effect. Identify the authority for each decision, what survives process loss, who can retry and when an operator must investigate. Include an unknown outcome after provider acceptance.
- Inspect `internal/platform/outbox/repair/`, `internal/platform/inbox/`, `tests/resilience/`, `tests/compatibility/messaging/` and the [restore procedure](../../operations/restore.md). Distinguish ordinary retries, exhausted work and safe redrive from simulations of independently restored histories, replication layouts and product-specific recovery objectives.
- For each expensive mechanism, name the concrete failure and the minimum remedy. Retain the implementation, simplify to a smaller integration example, leave a deployment exercise with its owner, or remove the requirement and its tests. A rare but credible irreversible loss can justify protection without an incident history.
- Update the owning code, operative guidance, named inventories and release claims together. A historical fixture may be removed when it protects only template version history. A stored job or event that a supported process can still encounter is a real reader obligation.

**Decision.** For a required effect, what detects a missing final delivery if a notice is lost? For a rebuildable projection, is current state sufficient? State any weakened guarantee and its recovery cost. No global exactly-once promise, arbitrary retention period or automatic retry of an uncertain external action.

**Starting check.** Start with `TestReconcileLostFinalDelivery`, `TestReplicatedDelivery`, `TestStaggeredRestore` in `tests/resilience/` and `TestMixedMessagingReleases` in `tests/compatibility/messaging/`. For each, identify the invariant a normal installation needs and any stronger deployment assumption.

## Acceptance

- Prove recovery after lost replies, process restart, duplicate delivery, an unavailable dependency and exhausted attempts. Observe the persisted business effect, the next caller’s result and safe operator action. Verify a normal control alongside the failure.
- Preserve the ability to distinguish unresolved work from successful completion. A missing history or ambiguous send cannot silently become a second successful operation.
- For each removed check, point to the surviving control or the explicitly retired promise. For each retained complex mechanism, give the failure that would return without it.
- Reconcile [the Messaging release decision](../../../tests/messaging-release.md) with the actual supported scope. Local simplification cannot establish a deployment guarantee or approve promotion.
