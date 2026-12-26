import assert from "node:assert/strict";
import { setTimeout as wait } from "node:timers/promises";
import createClient from "openapi-fetch";
import type { components, paths } from "./payments.js";
import { nextAction } from "./recovery.ts";

const client = createClient<paths>({ baseUrl: process.argv[2], redirect: "error" });
const budget = 10_000;
const signal = AbortSignal.timeout(budget);

function exactAmount(amount: number) {
  if (!Number.isSafeInteger(amount) || amount <= 0) throw new RangeError("Invalid minor units");
  return amount;
}
assert.throws(() => exactAmount(Number.MAX_SAFE_INTEGER + 1), RangeError);

// One intent, one key. Keep the demo token in memory only.
const params = { header: { "Idempotency-Key": JSON.stringify(crypto.randomUUID()) } };
const body: components["schemas"]["StartPaymentRequest"] = {
  reservation_id: crypto.randomUUID(),
  order_id: crypto.randomUUID(),
  amount_minor: exactAmount(1250),
  currency: "USD",
  payment_token: crypto.randomUUID(),
  pay_by_seconds: null,
};

function submit() {
  return client.POST("/v1/payments", { params, body, signal });
}

// The test drops the first reply. Replay once inside the known retention window.
await assert.rejects(submit(), TypeError);
const accepted = await submit();
assert.equal(accepted.response.status, 202);
assert.ok(accepted.data);
assert.equal(accepted.data.reservation_id, body.reservation_id);
assert.equal(accepted.data.status, "pending");

// Retain the same-origin Location even when the wait budget expires.
const location = accepted.response.headers.get("Location");
assert.equal(location, "/v1/payments/" + accepted.data.payment_id);
const delay = Number(accepted.response.headers.get("Retry-After"));
assert.ok(Number.isSafeInteger(delay) && delay > 0 && delay * 1000 <= budget);
await wait(delay * 1000, undefined, { signal });
const current = await client.GET("/v1/payments/{id}", {
  params: { path: { id: location.slice("/v1/payments/".length) } },
  signal,
});
assert.equal(current.response.status, 200);
assert.ok(current.data);
assert.equal(current.data.payment_id, accepted.data.payment_id);
assert.equal(exactAmount(current.data.amount_minor), body.amount_minor);
assert.equal(current.data.status, "pending"); // No settlement worker in this test.
assert.ok(Number(current.response.headers.get("Retry-After")) > 0);

// A competing intent for the same reservation must be reconciled, never retried.
const conflict = await client.POST("/v1/payments", {
  params: { header: { "Idempotency-Key": JSON.stringify(crypto.randomUUID()) } },
  body,
  signal,
});
assert.equal(conflict.response.status, 409);
assert.equal(conflict.error?.code, "conflict");
assert.equal(nextAction(409, conflict.error), "reconcile");
assert.equal(nextAction(409, { ...conflict.error, code: "idempotency_in_progress" }), "wait");

// Same HTTP status, different next steps. A future code must remain readable.
const problem = { status: 500, code: "outcome_unknown", title: "Unknown" };
assert.equal(nextAction(500, problem), "recover-original");
assert.equal(nextAction(500, { ...problem, code: "internal" }), "reconcile");
assert.equal(nextAction(500, { ...problem, code: "future_code" }), "reconcile");
