import assert from "node:assert/strict";
import { setTimeout as wait } from "node:timers/promises";
import createClient from "openapi-fetch";
import type { components, paths } from "./payments.js";
import { newIdempotencyParams, nextAction } from "./idempotency.ts";

const client = createClient<paths>({ baseUrl: process.argv[2], redirect: "error" });
const operationBudgetMs = 10_000;
const signal = AbortSignal.timeout(operationBudgetMs);

function requirePositiveMinorUnits(amount: number) {
  if (!Number.isSafeInteger(amount) || amount <= 0) {
    throw new RangeError("Payment amount in minor units must be a positive safe integer");
  }
  return amount;
}
assert.throws(() => requirePositiveMinorUnits(Number.MAX_SAFE_INTEGER + 1), RangeError);

const params = newIdempotencyParams();
const body: components["schemas"]["StartPaymentRequest"] = {
  reservation_id: crypto.randomUUID(),
  order_id: crypto.randomUUID(),
  amount_minor: requirePositiveMinorUnits(1250),
  currency: "USD",
  payment_token: crypto.randomUUID(),
  pay_by_seconds: null,
};

function submit() {
  return client.POST("/v1/payments", { params, body, signal });
}

await assert.rejects(submit(), TypeError);
const accepted = await submit();
assert.equal(accepted.response.status, 202);
assert.ok(accepted.data);
assert.equal(accepted.data.reservation_id, body.reservation_id);
assert.equal(accepted.data.status, "pending");

const location = accepted.response.headers.get("Location");
assert.equal(location, "/v1/payments/" + accepted.data.payment_id);
const retryAfterSeconds = Number(accepted.response.headers.get("Retry-After"));
const retryAfterMs = retryAfterSeconds * 1000;
assert.ok(Number.isSafeInteger(retryAfterSeconds) && retryAfterSeconds > 0 && retryAfterMs <= operationBudgetMs);
await wait(retryAfterMs, undefined, { signal });
const current = await client.GET("/v1/payments/{id}", {
  params: { path: { id: location.slice("/v1/payments/".length) } },
  signal,
});
assert.equal(current.response.status, 200);
assert.ok(current.data);
assert.equal(current.data.payment_id, accepted.data.payment_id);
assert.equal(requirePositiveMinorUnits(current.data.amount_minor), body.amount_minor);
assert.equal(current.data.status, "pending");
assert.ok(Number(current.response.headers.get("Retry-After")) > 0);

const conflict = await client.POST("/v1/payments", {
  params: newIdempotencyParams(),
  body,
  signal,
});
assert.equal(conflict.response.status, 409);
assert.equal(conflict.error?.code, "conflict");
assert.equal(nextAction(409, conflict.error), "reconcile");
assert.equal(nextAction(409, { ...conflict.error, code: "idempotency_in_progress" }), "wait");

const problem = { status: 500, code: "outcome_unknown" };
assert.equal(nextAction(500, problem), "recover-original");
assert.equal(nextAction(500, { ...problem, code: "internal" }), "reconcile");
assert.equal(nextAction(500, { ...problem, code: "future_code" }), "reconcile");
