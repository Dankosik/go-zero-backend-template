# Failure and recovery matrix

[Messaging guide](README.md) · [Verification plan](verification.md) · [Recovery procedure](recovery.md) · [Repository test plan](../../../tests/README.md)

These are interventions and acceptance criteria. See [current local cases](../../../tests/messaging.md) for executable checks. The [deployment owner](../../../tests/messaging-release.md) qualifies replica loss, independent backups, actual rollback and provider behavior. Use fresh connections, actual stored state and the next caller's observation. Pair every refusal with a successful control under otherwise matching conditions. An HTTP status, log line, pending count or job state alone cannot establish the business result.

## Producer and publication

| Fault | Observable state | Recovery owner | Action and proof |
| --- | --- | --- | --- |
| PostgreSQL unavailable before write | No confirmed decision | Orders and database operator | Check absence after recovery and retry K |
| InsertTx or serialization fails | Whole transaction must abort | Orders | Zero new draft, receipt and publication job for K |
| Business write fails after begin | No accepted operation | Orders | Read all participants through another connection and verify rollback |
| COMMIT reply lost | Client cannot decide from the error | Orders | If a reply is possible, return 500 `outcome_unknown`. Reconcile K without issuing a new key. Contrast with a proven pre-commit timeout |
| Equal requests overlap | One committed winner | Orders | One draft, one obligation and matching historical replies |
| Different input under K | Original binding unchanged | Orders | 422 `idempotency_payload_mismatch`, no overwrite or unauthorized disclosure. Verify a known in-progress intent and a stale revision give distinct 409 codes |
| Replay after an edit or expiry | Current state differs from the accepted snapshot | Orders | Verify the original status, values and representation version on an authorized retry even with Catalog offline |
| Catalog offline | New requests bounded, saved outcomes still reachable | Orders | Equal replay makes zero new Catalog calls. New intent fails within budget |
| JetStream offline | Publication backlog grows | Relay and broker operator | Inspect original obligation and compare the eventual accepted bytes |
| PubAck lost | Retryable outcome may hide acceptance | Relay | Retry E, inspect stream entries and one effect |
| Relay killed after PubAck | Running job and possibly delivered event | Maintenance leader and relay | Observe rescue, retry identity and the final subscriber effect |
| Repeat outside duplicate window | Multiple stream sequences for E | Audit | Prove two physical messages, one applied receipt and one effect |
| Change default stream with an old job outstanding | New configuration disagrees with the stored route | Relay owner | Confirm the original target or hold for authorized migration. Never report success on a different stream |
| Wrong reply prefix or ACL | Publish, pull, ACK or lookup cannot complete | Deployment owner | Show failure under wrong credentials, then successful permitted exchange and denial of a peer role's reply subscription |

## Delivery and recovery

| Fault | Observable state | Recovery owner | Action and proof |
| --- | --- | --- | --- |
| Consumer killed before COMMIT | No committed local decision | Audit | Deliver again, verify one committed effect |
| Consumer killed after COMMIT before ACK | Inbox and effect present | Audit | Observe real redelivery and unchanged mutation count |
| Consumer COMMIT response lost | Local outcome uncertain | Audit | Withhold ACK until outcome known, re-enter through the Inbox key |
| ACK lost | Redelivery possible | Audit | Match immutable fields, skip mutation and confirm progress |
| Same ID and different body | Digest conflict | Producer and subscriber | Retain original outcome and conflicting copy. Test both sides of broker suppression |
| Same ID and changed subject or attributes | Identity or origin mismatch | Producer and subscriber | Quarantine even when bytes match |
| Malformed or repeated headers | Identity may be unreadable | Subscriber | Retain all available spellings and values under the physical source identity. Block automatic redrive for malformed or conflicting identities |
| Old nanosecond timestamp and alternate spelling | Typed SQL time can hide a wire difference | Subscriber | An exact old repeat matches. A changed immutable value conflicts even when parsed SQL timestamps compare equal |
| Unknown event version | No compatible decoder | Subscription owner | Upgrade, then redrive original ID and bytes |
| Missing predecessor | Parked work with expected revision | Projection owner | Recover predecessor, verify legal effects and allow independent entities to progress |
| River attempts exhausted | Discarded job retains args | Job owner | Survive cleanup, authorize retry and reconcile result |
| Claim paused across deadline extension | Old revision remains runnable | Job owner | Old claim makes no transition. A replacement covers the new deadline and expires the draft once. Repeat with cancellation and check placement during lag |
| Repeated snoozes for an eligible kind | MaxAttempts alone may never expire | Job owner | Count and original age survive restart. Reach either limit and expose the unresolved obligation |
| Worker killed on final claim before Work | Rescue may discard with zero executions | Job owner | Compare business records independently of job state. Repeat after external success |
| Maintenance leader changes | Different client owns shared schema maintenance | Worker owner | Exercise old kinds, scheduled work, stuck work and retained cancellations |
| Consumer dies on final delivery | Pending may be zero despite missing effect | Subscription owner | Independent pass captures E before expiry |
| Advisory lost | Advisory stream has no record for E | Subscription owner | Locate the gap from retained messages and confirmed outcomes alone |
| Earlier delayed NAK holds AckFloor while a later delivery is exhausted | No advisory for the later message | Independent recovery command | Stop the main handler. Capture the later original before expiry and let the earlier handler settle without duplicating effects |
| FirstSeq advances during filtered lookup | An earlier position becomes unverifiable | Subscription owner | Reread bounds and generation, persist the uncertain range once and alert. Exclude history before subscription start |
| Stream recreated with reused sequence | Same name and position, different source history | Operator | Fence old coverage and verify the new physical quarantine key cannot collide with the old generation |
| Redrive interrupted after claim, after rollback or at COMMIT | Started attempt may outlive handler | Recovery operator | Reconcile by attempt ID. One effect and closure commit together. No lost budget, stale failure overwrite or automatic replay of conflicting evidence |
| Quarantine write fails | No safe terminal acknowledgement | Subscriber and database operator | Confirm the original remains available from retained history or recovery source |
| Provider succeeds and reply disappears | Uncertain intent | Provider integration owner | Inquire under original reference, prove no second charge or premature reservation release |

## Capacity, shutdown and rollout

| Fault | Observable state | Recovery owner | Action and proof |
| --- | --- | --- | --- |
| Stream full | New publications rejected | Broker operator and relay | Confirm old retained messages remain until expiry and new obligations stay in River |
| Database nearing capacity | WAL, wait and backlog growth | Database operator and API owner | Limit new work before write failure and check replay still succeeds |
| Database out of disk | Commits may stop completing | Database operator | Recover space safely, reconcile confirmed and ambiguous operations |
| Capacity signal goes stale or WAL grows while the job table stays small | Table size alone understates risk | Operator and API owner | Close new writes when safe headroom is unknown. Keep authorized replay reachable and reopen after fresh evidence even if vacuum retained allocated pages |
| SIGTERM with buffered callbacks | Unadmitted and active deliveries coexist | Consumer owner | No new business work after closure. Join admitted work, observe actual connection closure and recover even a final buffered delivery |
| Worker forced down during drain | In-flight work may be outstanding | Process owner | Restart, observe rescue or redelivery and prove no extra effect |
| New kind unknown to old leader | Risk of premature discard or decode failure | Release owner | Block writers until compatible readers and leaders are in place |
| Rollback after incompatible write | Old binary cannot interpret current state | Release owner | Fence writers and repair forward without deleting history |
| Independently timed backups | Producer, event history and Inbox disagree | Operators and service owners | Compare surviving identities, repair proven gaps and record any residual loss |
| Missing declared worker or application login | Role manifest disagrees with provisioning | Migration owner | Refuse the release, then prove a worker-only database succeeds without an undeclared app role |
| Session lost or process killed during River bootstrap | Partially admitted or applied history | Migration owner | No concurrent unprotected DDL. Verify the approved prefix and resume only missing work, including after a committed River step |

Close each case only when an independent read proves the outcome or an accountable owner explicitly accepts a documented unresolved consequence. Include one fresh, valid operation after recovery. Keep the tests for [lifecycle and resource isolation](operations.md) and [external effects](delivery.md#external-effects) alongside this matrix.
