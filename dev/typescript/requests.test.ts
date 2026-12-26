import createClient from "openapi-fetch";
import type { paths } from "./invitations.js";
import type { paths as mailPaths } from "./invitations-jobs.js";

const client = createClient<paths>();
const body = { email: "alex@example.test" };
const params = { header: { "Idempotency-Key": JSON.stringify(crypto.randomUUID()) } };
client.POST("/v1/invitations", { params, body });
// @ts-expect-error The Idempotency-Key header is required.
client.POST("/v1/invitations", { body });
// @ts-expect-error Email must be a string.
client.POST("/v1/invitations", { params, body: { email: 123 } });

const mail = createClient<paths & mailPaths>();
const route = "/v1/invitations/{id}/resends";
const resend = { ...params, path: { id: crypto.randomUUID() } };
mail.POST(route, { params: resend });
// @ts-expect-error The common API has no local mail operations.
client.POST(route, { params: resend });
// @ts-expect-error Resending accepts no body.
mail.POST(route, { params: resend, body: {} });
// @ts-expect-error Resending requires the invitation ID.
mail.POST(route, { params });
// @ts-expect-error Resending requires an operation key.
mail.POST(route, { params: { path: resend.path } });
