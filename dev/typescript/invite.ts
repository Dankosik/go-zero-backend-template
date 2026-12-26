import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import createClient from "openapi-fetch";
import type { paths } from "./invitations.js";
import type { paths as mailPaths } from "./invitations-jobs.js";
import { newIdempotencyParams, nextAction } from "./idempotency.ts";

const client = createClient<paths & mailPaths>({
  baseUrl: process.argv[2],
  headers: { Authorization: "Bearer " + readFileSync(0, "utf8") },
  redirect: "error",
  signal: AbortSignal.timeout(10_000),
});

const params = newIdempotencyParams();
const body = { email: "alex@example.test" };

function submit() {
  return client.POST("/v1/invitations", { params, body });
}

const created = await submit();
assert.equal(created.response.status, 201);
assert.ok(created.data);
assert.equal(created.response.headers.get("Location"), "/v1/invitations/" + created.data.id);

const replay = await submit();
assert.equal(replay.response.status, 201);
assert.equal(replay.data?.id, created.data.id);

const changed = await client.POST("/v1/invitations", { params, body: { email: "second@example.test" } });
assert.equal(changed.response.status, 422);
assert.equal(nextAction(changed.response.status, changed.error), "check-original-intent");

const resendParams = { ...newIdempotencyParams(), path: { id: created.data.id } };
function resend() {
  return client.POST("/v1/invitations/{id}/resends", { params: resendParams });
}

const accepted = await resend();
assert.equal(accepted.response.status, 202);
assert.ok(accepted.data);
assert.equal(accepted.data.invitation_id, created.data.id);
assert.match(accepted.data.request_id, /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/);
assert.equal(accepted.response.headers.get("Location"), created.response.headers.get("Location"));
const recovered = await resend();
assert.equal(recovered.response.status, 202);
assert.deepEqual(recovered.data, accepted.data);
