import type { components as Invitations } from "./invitations.js";
import type { components as Payments } from "./payments.js";

type Problem = Invitations["schemas"]["Problem"] | Payments["schemas"]["Problem"];

// Recovery needs the original owner, key and intent within the receipt window.
// Outside that window or without the original request, stop and reconcile.
export function nextAction(status: number, problem?: Problem) {
  if (!problem || problem.status !== status) return "reconcile";
  if (status === 500 && problem.code === "outcome_unknown") return "recover-original";
  if (status === 409 && problem.code === "idempotency_in_progress") return "wait";
  if (status === 422 && problem.code === "idempotency_payload_mismatch") return "check-original-intent";
  return "reconcile";
}
