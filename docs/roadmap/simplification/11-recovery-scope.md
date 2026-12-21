# S11 — Keep recovery proportional to real obligations

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** Keep safe recovery for normal commercial failures. Remove template-only guarantees and their machinery when no retained consumer or reachable failure justifies them. Protect recorded work and irreversible external effects.

## Current checks

Trace a commit through publication, consumer commit, acknowledgement and any external effect. Inspect [loss of final delivery](../../../tests/resilience/reconcile_test.go), [retained history](../../../tests/compatibility/messaging/README.md), [restore ownership](../../operations/restore.md) and the [release decision](../../../tests/messaging-release.md). Document any residual loss window and the intervention required.

[Original task and baseline](https://github.com/Dankosik/go-zero-backend-template/blob/3beb9adac128105c42d15b5507f4b24c1a3def1a/docs/roadmap/simplification/11-recovery-scope.md)

## Acceptance

- Prove recovery after lost replies, process restart, duplicate delivery, an unavailable dependency and exhausted attempts. Observe the persisted business effect, the next caller’s result and safe operator action. Verify a normal control alongside the failure.
- Preserve the ability to distinguish unresolved work from successful completion. A missing history or ambiguous send cannot silently become a second successful operation.
- For each removed check, point to the surviving control or the explicitly retired promise. For each retained complex mechanism, give the failure that would return without it.
- Reconcile [the Messaging release decision](../../../tests/messaging-release.md) with the actual supported scope. Local simplification cannot establish a deployment guarantee or approve promotion.
