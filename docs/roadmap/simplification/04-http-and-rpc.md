# S04 — Keep HTTP and RPC behavior visible without scaffolding

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** A first application edit, a broken HTTP response and a peer outage remain observable after the service scaffolds disappear. The tests should exercise actual handlers and processes, independently of the files a generator used to emit.

## Current checks

Run `just foundation` and follow [the readiness controls](../p0/04-readiness.md). The [service policy](../../../dev/policy/service-tests.json) selects the edited operation. [Process cases](../../../dev/policy/contract-tests.txt) and [Orders replay](../../../tests/e2e/README.md) protect different dependency guarantees.

[Original task and baseline](https://github.com/Dankosik/go-zero-backend-template/blob/3beb9adac128105c42d15b5507f4b24c1a3def1a/docs/roadmap/simplification/04-http-and-rpc.md)

## Acceptance

1. A logic-only edit selects the operation test. The normal request with value 5 returns 10. Changing the multiplier to 3 fails on 15 versus 10. Deleting a required case or replacing it with an unrelated pass still fails. A package that legitimately lacks tests can build.
2. Start a remote-only operation with the peer absent. Observe live 200, ready 503 and a bounded failure. Restore the peer, interrupt it and restore it again. Required calls recover without process replacement. A genuinely local operation still works without its unused peer.
3. Interrupt required database access. Only the affected serving path loses readiness. Separately, Orders can return an authorized saved result with Catalog down while new dependent work fails.
4. Exercise cancellation and drain with an active request. Verify the response and process exit using the [foundation checks](../../../tests/foundation.md). Keep ordinary tests Docker-free.
