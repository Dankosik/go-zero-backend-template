export function newIdempotencyParams() {
  // The HTTP header requires a UUID enclosed in double quotes.
  return { header: { "Idempotency-Key": JSON.stringify(crypto.randomUUID()) } };
}
