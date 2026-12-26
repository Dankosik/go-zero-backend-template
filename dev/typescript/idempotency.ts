export function newIdempotencyParams() {
  return { header: { "Idempotency-Key": JSON.stringify(crypto.randomUUID()) } };
}

type RecoveryProblem = { status: number; code: string };

export function nextAction(responseStatus: number, problem?: RecoveryProblem) {
  if (!problem || problem.status !== responseStatus) return "reconcile";
  if (responseStatus === 500 && problem.code === "outcome_unknown") return "recover-original";
  if (responseStatus === 409 && problem.code === "idempotency_in_progress") return "wait";
  if (responseStatus === 422 && problem.code === "idempotency_payload_mismatch") return "check-original-intent";
  return "reconcile";
}
