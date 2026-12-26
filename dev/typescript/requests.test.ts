import createClient from "openapi-fetch";
import type { paths } from "./invitations.js";

// Compile only. Weakening either requirement makes an unused directive fail tsc.
const client = createClient<paths>();
const body = { email: "alex@example.test" };
const params = { header: { "Idempotency-Key": JSON.stringify(crypto.randomUUID()) } };
client.POST("/v1/invitations", { params, body });
// @ts-expect-error The Idempotency-Key header is required.
client.POST("/v1/invitations", { body });
// @ts-expect-error Email must be a string.
client.POST("/v1/invitations", { params, body: { email: 123 } });
