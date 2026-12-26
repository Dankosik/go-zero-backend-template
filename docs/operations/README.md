# Operations and recovery

[Release handoff](release.md) · [Independent restore](restore.md) · [Observability decision](../decisions/006-observability.md) · [Security](../../SECURITY.md)

Portable observability artifacts (dashboards, alert rules, and read-only diagnostic SQL views) live outside `docs/` under `deploy/`. Environment owners operate collectors, metrics/log/trace storage, alert routing, backups, and access controls; services remain runnable without an external monitoring stack.

## Safety invariants

1. **Absent metrics never prove absent work.** Stopped workers, missing maintenance leaders, crash-stranded external sends, expired mandatory notifications, and missed final broker deliveries can emit zero failure counters. Verify authoritative database state before declaring queues or deliveries healthy.
2. **Aggregate alerts never authorize mutations.** Alerts narrow where to look; never retry an email, re-charge a payment, or release a reservation from an alert alone.
3. **Protect correlation data.** Keep raw keys, credentials, payloads, tokens, and unfiltered driver errors out of alerts, metrics, and shared logs. Restrict diagnostic database views to least-privilege read-only roles separate from application and worker credentials.

## Runtime and probes

* **Liveness versus readiness:** Liveness confirms the process responds and bypasses request admission and drain. Readiness confirms admission is open and required dependencies (trust material, authoritative database access, required peers) can serve real operations. Optional display caches and telemetry collectors never fail readiness.
* **Fail-closed startup:** Missing or invalid configuration, trust bundles, certificates, or required database privileges fail before opening listeners or claiming work—keep prior healthy replicas serving until the replacement passes readiness.
* **Graceful drain:** On termination signal, immediately fail readiness and refuse new work while letting admitted in-flight work settle within a bounded drain budget, then close outbound clients, flush telemetry concurrently within budget, and close database pools last. Size supervisor termination grace periods above the process shutdown budget plus ingress withdrawal time.
* **Trust and credential rotation:** Mounted certificates, CA bundles, passwords, and API keys are loaded at startup and rotated through staged rolling replacements with overlapping trust roots (verify fresh connections on every role before retiring old credentials, since existing sessions outlive password changes). OIDC signing keys rotate by publishing overlapping public keys before switching signers.

## Go runtime and container resources

Long-running services rely on Go's native container-aware scheduler and garbage collector without in-process cgroup overrides, and emit a startup runtime log alongside optional OpenTelemetry runtime metrics so operators can verify the active envelope:

* **Soft memory limit (`GOMEMLIMIT`) and `GOGC`:** Leave `GOGC` at its default (`100`) unless measured GC CPU and steady memory headroom justify tuning. Always derive `GOMEMLIMIT` in deployment templates from the container memory limit `L` with a fixed minimum headroom for non-Go memory (binary pages, kernel socket buffers, page tables, and GC soft overshoot): `min(0.90 * L, L - R_fixed)` (starting around `64–128 MiB` fixed headroom for a static pure-Go container; account for any extra in-process buffers or FIPS memory). Never pass `100%` of `limits.memory` directly via Kubernetes Downward API, and note Kubernetes `Mi` versus Go `MiB` unit syntax.
* **CPU limits versus requests-only (`GOMAXPROCS`):** Leave `GOMAXPROCS` unset whenever container CPU limits or CPU sets are configured so Go's container-aware scheduler can adjust dynamically (including across in-place pod resizes). Setting `GOMAXPROCS` explicitly disables dynamic updates. In requests-only pods without CPU limits on large nodes, Go sees host CPUs; override `GOMAXPROCS` (or pin a CPU set) only when measured scheduler or memory overhead justifies it, and similarly compare `GOMAXPROCS=1` only on CPU-bound containers with limits of one CPU or less showing measured CFS throttling.
* **Host and cluster environment:** Prefer `madvise` or `never` for Linux Transparent Huge Pages on container nodes; if nodes force `THP=always` and inflate container RSS, pass `GODEBUG=disablethp=1` in the deployment environment as a temporary mitigation rather than baking it into images. Because static pure-Go binaries use Go's native DNS resolver without a built-in cache, configure Kubernetes `ndots:2` or a node-local DNS cache to avoid search-path query amplification. Size container PID and open-file hard limits above expected concurrency, keep `terminationGracePeriodSeconds` above the service shutdown budget plus ingress drain time, and retain `GODEBUG=tlsmlkem=0,tlssecpmlkem=0` as an emergency deployment fallback only if a legacy external TLS middlebox rejects post-quantum handshakes.
* **Interpreting runtime signals:** A GC CPU limiter alert means the garbage collector hit its CPU cap trying to defend `GOMEMLIMIT` and is permitting heap growth toward OOMKill—compare live heap, Go-managed memory, and container RSS before raising memory limits or fixing an allocation/retention defect. High scheduler wait latency alongside growing runnable goroutines points to CFS CPU throttling or CPU saturation rather than downstream I/O waits; verify container cgroup CPU throttling metrics alongside runtime telemetry.

## HTTP and RPC failures

Separate four failure classes before acting—each requires a different response:

* **Access refusal:** Authentication or authorization denied before execution. Inspect token profile, issuer trust, scope, peer mTLS identity, or current resource membership; never loosen authorization or restart replicas to mask denials.
* **Overload or drain:** Process admission limits reached or graceful shutdown in progress. Confirm whether replicas are draining, inspect downstream pool or peer saturation, and preserve idempotent replay paths while shedding new writes.
* **Dependency or trust-source failure:** Required upstream peer, identity provider, or authorization store timed out or became unavailable. Separate caller budget exhaustion (check upstream latency first) from peer outage; optional preview paths may degrade explicitly while required operations fail closed.
* **Unknown write outcome:** Connection drop or timeout occurred after commit dispatch (or on an unconfirmed downstream write). Never infer rollback from a timeout or generic error—correlate via operation reference across logs or authoritative primary receipts, and recover strictly by retrying the original request under its original idempotency key.

## Database and pool failures

Never treat connection-pool exhaustion as a SQL error, and never raise pool limits above cluster connection budgets (which must cover overlapping rollout replicas, workers, dedicated listener sessions, migrations, and operator reserve):

* **Pool saturation:** Distinguish slow connection construction (TLS/network/authentication stalls) from queries holding all pool slots. Inspect active database sessions and lock blockers before adjusting limits.
* **Operation and commit errors:** Separate statement/lock timeouts, serialization or deadlock rollbacks (confirmed non-commit), revoked privileges or non-primary targets, transport drops, and post-dispatch commit uncertainty.
* **Lost commit replies:** Verify durable state over a fresh primary connection using the original scoped idempotency key before retrying or initiating compensating actions.
* **Optional cache outages:** Keep authoritative writes and readiness serving, coalesce cache misses to protect the primary database, fail open on cache errors or invalid payloads, and rotate cache namespaces after history discontinuities.

## Jobs and delivery recovery

Inspect authoritative state before authorizing any repair—never mutate queue rows manually or auto-replay malformed records:

* **Stalled or exhausted local jobs:** Check maintenance leader liveness, overdue queue age, and retained discarded or cancelled rows directly in the owning database. Separate transient pre-dispatch failures from post-dispatch uncertainty.
* **Payment uncertainty:** Hold dependent business state (such as reserved stock) and query the gateway under the original stable reference before retrying or confirming settlement.
* **Outbox and broker delivery:** Verify retained publication jobs, retained broker stream history (using standard NATS stream inspection tooling), and subscriber inbox receipts independently. Republishing uses original immutable bytes and event identity only after confirming absence within surviving history.
* **Subscriber quarantine and redrive:** Inspect open quarantine rows through read-only diagnostic views and check broker streams and consumer advisories when investigating exhausted or missed final deliveries. Fix root causes before replaying quarantined records transactionally through the affected subscriber's inbox redrive path so business effects, deduplication receipts, and quarantine closure commit atomically.
* **Independent store rollback:** Whenever any database, broker stream, or durable consumer may have rolled back or diverged in time, stop writers and follow [Independent restore](restore.md).

### Mail acceptance and duplicate risk

`sent` records acceptance by the provider or SMTP relay. Only independent delivery evidence can establish what reached the recipient. The provider can accept mail before the worker receives the reply or commits its receipt. A pending, failed or cancelled row can therefore coexist with an accepted message. The attempt counter measures locally recorded outcomes, including preparation failures, and can miss a crash after submission.

Choose the transport according to the product's tolerance for duplicates.

* **Resend HTTP** uses the delivery ID as the idempotency key. [Resend documents a 24-hour window](https://resend.com/docs/dashboard/emails/idempotency-keys) for returning the original acceptance on an identical request. Keep the same account, sender settings, recipient, template version, inputs and rendered content across retries and rollouts. Preparation runs again. A concurrent request can be retried, while changed parameters under the same key cause a terminal conflict. After the window, the same key can send another message. Keep the entire retry horizon within that window if relying on deduplication.
* **SMTP** derives Message-ID from the delivery ID and sender domain for correlation. If the relay accepts the message and its final reply is lost, a retry can submit a second copy with the same Message-ID. [SMTP acceptance](https://www.rfc-editor.org/rfc/rfc5321.html#section-6.1) provides no general deduplication guarantee.

For an uncertain result, use the read-only mail backlog to correlate the delivery ID, deadline, reason code and queue state. Include expired mandatory notices for the product's source kinds. Keep addresses, message bodies, raw job data and provider replies out of incident reports.

1. Check the original submission against the provider or relay records. Leave eligible retries to the existing job within its attempt limit, including any provider retry delay. A missing or discarded job requires investigation.
2. Stop further sends when permission is revoked or `send_by` expires. Each preparation checks current eligibility. A revocation after that check or a deadline after dispatch cannot recall an in-flight message. Escalate an unmet mandatory notice to its owner.
3. If acceptance is uncertain, parameters changed or the deduplication window may have elapsed, escalate before authorizing any additional send. Preserve the original evidence. Never rotate the key, switch transports or extend the deadline to bypass a refusal.

### Payments settlement mode

The release owner chooses `local` for standalone settlement or `events` when settlement must also enqueue publication. Older databases have no declaration. Tables, grants and past jobs cannot establish the intended obligation. Confirm it with the owner before running the selected migrator, even for an empty database.

1. Pause intake. Reconcile open payments against provider evidence, outstanding publications against broker acknowledgements and dependent reservations against their decisions. Drain workers and relays and disable restarts of old binaries. Earlier builds can claim work without checking the mode. Verify the backlog again after shutdown.
2. For a first installation or upgrade, run the chosen profile. Its initial declaration becomes part of the migration history. Reusing the opposite profile fails the history check. To switch later, retain the original migration files and checksums in every subsequent release. Append a migration that checks the previous mode and changes it under release authority. Update the expected mode in the postconditions. Postpone the switch while any outstanding obligation or retained job needs a reader the new profile lacks.
3. Rerun the release migrator, verify one matching declaration and read-only worker access, then start compatible workers and the relay for `events`. Check reconciliation and trace a payment through its fact and any required publication and reservation decision before reopening intake.

Rollback requires a build that enforces the declared mode and understands every retained obligation. If none is available, keep processing stopped and repair forward. Never reconnect an unchecked binary or edit the migration ledger to force a profile change.

### Overdue payments

Payments owns manual review. Use the read-only saga view to count uncertain or processing payments past their payment deadline and find the oldest delay. An overdue payment without a live settlement job gets one automatic status inquiry, even if queue history is missing. A scan takes one unlocked payment at a time. Size the scan cadence against the product backlog and provider limits.

The worker marks the payment for review before contacting the provider. If the inquiry is interrupted or inconclusive, keep the reservation held. After provider recovery, an authorized Payments operator can enqueue a reconciliation job through River with the original payment ID. This job only requests status. Verify the terminal fact, any required publication and the dependent reservation decision separately. Escalate missing or conflicting evidence to the provider.

Only the execution worker may resume an uncertain dispatch. The provider must confirm that the previous attempt was never accepted and cannot take effect later. Its adapter must distinguish this guarantee from an empty lookup. Reuse the original payment ID and terms within the provider's deduplication window and recheck the dispatch deadline after locking the payment. Once processing is confirmed, use inquiries only and require the same provider and charge reference. An expired deadline alone cannot release a reservation after dispatch. To redeliver a notification, recover the original publication with its event identity.

The schedule starts on leader acquisition. Keep compatible readers for every leader role once new jobs or review markers exist.
