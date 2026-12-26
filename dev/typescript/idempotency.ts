/** Create these parameters once per operation intent and reuse them for any replay of that request. */
export function newIdempotencyParams() {
  // The HTTP header requires a UUID enclosed in double quotes.
  return { header: { "Idempotency-Key": JSON.stringify(crypto.randomUUID()) } };
}

type RecoveryProblem = { status: number; code: string };

/**
 * Classifies the response. Before replaying, the caller must confirm that the
 * receipt window is still open and the original owner, key and intent are
 * available. Otherwise, stop and reconcile.
 */
export function nextAction(responseStatus: number, problem?: RecoveryProblem) {
  if (!problem || problem.status !== responseStatus) return "reconcile";
  if (responseStatus === 500 && problem.code === "outcome_unknown") return "recover-original";
  if (responseStatus === 409 && problem.code === "idempotency_in_progress") return "wait";
  if (responseStatus === 422 && problem.code === "idempotency_payload_mismatch") return "check-original-intent";
  return "reconcile";
}
