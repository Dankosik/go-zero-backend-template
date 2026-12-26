import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import createClient from "openapi-fetch";
import type { paths } from "./invitations.js";
import { newIdempotencyParams } from "./idempotency.ts";
import { nextAction } from "./recovery.ts";

const client = createClient<paths>({
  baseUrl: process.argv[2],
  headers: { Authorization: "Bearer " + readFileSync(0, "utf8") },
  redirect: "error",
  signal: AbortSignal.timeout(10_000),
});

// Keep the original request in memory for the same caller and team.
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

// Deliberate misuse to verify that the client stops on changed intent.
const changed = await client.POST("/v1/invitations", { params, body: { email: "second@example.test" } });
assert.equal(changed.response.status, 422);
assert.equal(nextAction(changed.response.status, changed.error), "check-original-intent");
