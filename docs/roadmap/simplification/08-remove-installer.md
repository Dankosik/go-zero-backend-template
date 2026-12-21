# S08 — Retire the component installer and template updates

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** An agent can bring a technical change into a product with edited files using an ordinary reviewed source change. Products own their copies and need no recorded template revision or automatic update protocol.

## Current checks

Use [ordinary source adoption](../../development/README.md#use-a-pattern-in-a-product) and [retirement checks](../../architecture/messaging/product.md#retire-a-process). Keep applied SQL, recorded obligations and product-owned policy intact. Review a small change and its regression test in a product-only checkout.

[Original task and baseline](https://github.com/Dankosik/go-zero-backend-template/blob/3beb9adac128105c42d15b5507f4b24c1a3def1a/docs/roadmap/simplification/08-remove-installer.md)

## Acceptance

1. Take a small correction and its regression test into an independently edited product. Use different module paths and preserve a local business rule, configuration and applied SQL. The test distinguishes the original defect from the corrected behavior.
2. Repeat without access to the starter’s Git history. Build and exercise the product with no update command. Inspect the diff for unintended changes, especially policy exceptions and local credentials.
3. Show where an operator checks outstanding jobs, deliveries and quarantine before retiring an actual process. Template removal never implies deleting product data.
4. The retained suite runs without installer tests. No active workflow or guide invokes the removed installer.
