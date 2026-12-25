# Saga choreography

[Pattern catalog](../README.md) · [Event contracts](../../architecture/messaging/contracts.md) · [Inventory](../../../examples/inventory/README.md) · [Payments](../../../examples/payments/README.md)

Architectural study · 2026-12-16

**Autonomous participants converge without a central coordinator by committing obligations locally, acting only on authoritative evidence from the prior decision owner, and publishing durable outcomes.** For the last flight seat, releasing a hold on payment timeout lets a second buyer take it before a lost receipt arrives. Confirmed purchase = one payment + one seat; cancelled purchase = neither charge nor hold: **timeout justifies investigation; release requires evidence the payment obligation is closed**, even if waiting costs a sale.

## Original saga vs. independent participants

Garcia-Molina & Salem split long transactions into separately committed steps with reverse-order compensations (cancel the specific booking rather than restoring a seat count that erases another buyer’s seat; intermediate states are visible; [*Sagas*, SIGMOD 1987, pp. 249–251](https://www.cs.cornell.edu/andru/cs711/2002fa/reading/sagas.pdf#page=1)). Their centralized DB shared a recovery log between saga execution component (SEC) and transaction manager (TM): abort rolled back step 3 *before* compensating 2 and 1, supported forward recovery, retained recovery programs, and repaired failing compensators ([pp. 252–255](https://www.cs.cornell.edu/andru/cs711/2002fa/reading/sagas.pdf#page=4)).

Without shared commit, uncertainty sits between owners — warehouses track per-order promises after DB locks end ([Helland, CIDR 2007, pp. 139–141](https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf#page=8)):

| Centralized SEC | Independent distributed participants |
| --- | --- |
| Knows committed vs. due steps | Owner commits decision + publication obligation; next owner commits acceptance + unfinished work together. |
| Knows active tx aborted | Payments proves external outcome or obtains cancellation blocking later charges (local logs prove only local writes). |
| Invokes next compensation | Compensating owner recognizes authorizing evidence across redelivery/reordering. |
| Runs older compensations post-restart | Independently deployed services retain identities, terms, and recovery rules for open purchases. |

## Checkout choreography

```text
Orders (A) --placed--> Inventory (H1) --reserved--> Payments (P1) --charge--> Provider
  Success:  Provider -> Payments --secured--> Inventory (confirm H1 -> confirmed) & Orders (confirm on both)
  Refusal:  Provider -> Payments --refused--> Inventory (release H1 -> released) & Orders (cancel on both)
```

Inventory checks capacity and grants exclusive hold `H1` atomically (competing last-seat placements fail pre-payment); transport delivers without authority; Orders confirms or cancels once both matching facts arrive in either order.

### Where the shop directs recovery

“Stock reserved” states a committed fact; “Charge this amount” or “release requested” directs work even on pub-sub (Hohpe & Woolf, [*EIP* 2003](https://www.informit.com/store/enterprise-integration-patterns-designing-building-9780321200686) ch. 5, [Command](https://www.informit.com/articles/article.aspx?p=1398616) / [Event](https://www.informit.com/articles/article.aspx?p=1398616&seqNum=3)). Taking Orders offline post-placement splits designs: above, Payments and Inventory still settle `H1` while buyer status lags; in Orders-directed compensation, failure routes via Orders to request release, stalling release while Orders is down. Emitting `reservation confirmed` exposes Inventory completion.

**Implemented Variant A:** This repo implements direct settlement (one logical payment per reservation; Payments emits `payments.outcome.v1` and Inventory confirms/releases `H1` via Inbox without Orders mediating release) in [`examples/inventory`](../../../examples/inventory/README.md) and [`examples/payments`](../../../examples/payments/README.md), verified in [`saga_test.go`](../../../examples/inventory/integration/saga_test.go) and [`saga_adoption_test.go`](../../../tests/adoption/saga_adoption_test.go).

## What makes a release safe

[Correlation Identifiers](https://www.informit.com/articles/article.aspx?p=1398616&seqNum=6) (Hohpe & Woolf ch. 5) match replies to requests, while split payments can share one order number ([Ruecker, *Practical Process Automation*, 2021, ch. 9 p. 177](https://f.hubspotusercontent10.net/hubfs/4513465/Campaigns/Practical%20Process%20Automation/FINALPracticalProcessAutomation_Camunda%5B1%5D.pdf#page=197)):

| Identity | Protected decision |
| --- | --- |
| Placement `A` + hold `H1` | Inventory acts only on `H1`; later hold `H2` on same order/seat is distinct. |
| Payment `P1` + provider ref | Bound pre-dispatch to `H1`, buyer, amount, currency; enables inquiry if first reply vanishes. |
| Reversal `R1` -> `P1` | Lost reversal reply retries to recover same reversal without double-refunding. |
| Publication + cause | Detects redelivery and traces cause; distinct messages can still target same business effect. |

### A successful charge with no answer

A lost charge reply is locally indistinguishable from a lost request ([Request idempotency](request-idempotency.md#when-the-payment-provider-has-already-acted)): releasing on silence sells a paid seat; confirming gives an unpaid one. Past deadline, Payments marks `P1` for investigation while `H1` stays held (Orders shows under review); inquiry by original ref confirms charge, emits `payment secured`, and confirms `H1`.

| Evidence for `P1` | Permitted action |
| --- | --- |
| Final refusal or effective cancel blocking later charge | Publish definitive outcome; Inventory may release active `H1`. |
| Timeout, accepted cancel request, or empty lookup while execution remains possible | Keep `H1`, reconcile `P1`; retry charge only if wanted and provider still deduplicates `P1`. |
| Charge verified | Confirm sale if authorized; if withdrawal won, check if reversal is due. |
| Final reversal, no charge or further collection | Publish outcome; Inventory may release `H1`. |
| Provider cannot resolve `P1` | Keep open and escalate; resale policies must fund replacement/refund if buyer proves payment. |

* **Late success racing withdrawal:** Payments serializes buyer withdrawal against accepting checkout. If withdrawal wins and cancel reveals late `P1` success, keep `H1` held during reconciliation: verify charge + cancel, issue `R1` if cancel failed (avoid double refund if cancel neutralized `P1`; reconcile `R1` on lost reply), and release `H1` once only after final reversal. Once `payment secured` commits (even unpublished), withdrawal is too late (finish confirmation; return is a new op). Stale receipts post-reversal cannot reopen sales; receipts contradicting refusal require provider-history investigation.
* **Timer release (remove the guard):** Confirmation beating timer rejects stale release. If timer release wins and another buyer takes `H2`, late confirmation for `H1` **cannot steal `H2`** — halt auto-fulfillment, flag conflict, fund replacement/refund (write serialization protects stock while leaving a paid buyer seatless; Ruecker [ch. 9 pp. 187–193](https://f.hubspotusercontent10.net/hubfs/4513465/Campaigns/Practical%20Process%20Automation/FINALPracticalProcessAutomation_Camunda%5B1%5D.pdf#page=207)).
* **Repeated release:** If Inventory releases `H1`, crashes pre-ACK, and `H2` takes the seat, redelivered refusal, a separate copy, and repeated release requests must all return `H1`’s recorded release (`available` stays `0`; message-ID dedup misses separate copies).
* **Cancel-before-placement tombstone:** Refusal for `H1` cannot validly precede `H1` (missing `H1` = gap, bad ref, or restore -> reconcile). Independent cancel of `A` can beat placement: record `A` cancelled through replay window, touch no stock, decline late placement (if `H1` exists, apply evidence rules). Caitie McCaffrey ([*Distributed Sagas*, 2017, slides 49–58](https://speakerdeck.com/caitiem20/distributed-sagas-a-protocol-for-coordinating-microservices)): tombstones make single-placement booking/cancel commute, not late sales vs. scarce reallocation. Fencing ([Kleppmann](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html#making-the-lock-safe-with-fencing)) protects only enforcing stores — Inventory cannot stop an external charge.

## Invariants, silence, and coordination trade-offs

* **Semantic lock & pivot:** Model `pending` explicitly, guard competing transitions, freeze terms at hold (rechecking mutable price post-charge leaves paid unqualified orders; [Richardson](https://microservices.io/post/microservices/2019/07/09/developing-sagas-part-1.html)); lost sales during `H1` survive compensation. Schuldt et al. ([2002 pp. 7–8](https://people.inf.ethz.ch/alonso/PAPERS/schuldt-etal-TODS.pdf#page=7)) separate compensatable steps, irreversible pivots, and retriable steps guaranteed to finish in finite attempts (stronger than retry permission). Keep seat/terms valid past pivots; reversible auth+capture defers the pivot if validity covers wait and failed capture has an owner.
* **Safety & progress:** Safety = single grant, mutually exclusive confirm/release on `H1`, single charge, one evidence-backed disposition, authoritative matching facts (reordering delays completion without altering outcome). Progress = [outbox](transactional-outbox.md), [inbox](transactional-inbox.md), [external recovery](request-idempotency.md#when-the-payment-provider-has-already-acted), retained old identities/rules (escalate expired replays), recovering participants, and eventual definitive evidence/remedy.
* **Silence detection:** Monitor overdue placements from Orders’ durable records (streams miss unpublished placements); verify authoritative state before repair. Alerting observes; deciding confirm/release and directing next steps coordinates; self-checking own unfinished work does not hijack the flow (Hohpe & Woolf ch. 7, [Process Manager](https://www.enterpriseintegrationpatterns.com/patterns/messaging/ProcessManager.html)).

| Missing result | Who notices | Who moves forward |
| --- | --- | --- |
| Reservation decision | Orders checks overdue placements | Orders recovers unpublished placement or Inventory resumes. |
| Payment result | Inventory flags aging hold; Payments checks unresolved intents | Payments verifies acceptance and reconciles `P1` with provider. |
| Release post-refusal | Orders flags incomplete cancel | Inventory checks `H1` and finishes/republishes release. |
| Conflicting receipts | Payments escalates refs + remedies | Ops gets external proof or authorizes remedy; each owner records its part. |

**Choreography vs. orchestration:** A durable orchestrator owns sequence, timers, and requests while participants still own effects:

| History | Choreography | Durable orchestrator |
| --- | --- | --- |
| Success | Inventory reacts to payment; Orders joins. | Requests reserve, payment, confirm sequentially. |
| Definitive refusal | Inventory releases; Orders awaits release. | Records release due, requests it, awaits proof. |
| Charge succeeded, reply lost | Payments reconciles `P1`, `H1` held. | Timer flags step; asks Payments to resolve `P1` (cannot prove provider state). |
| Withdrawal races success | Payments serializes choice and cleans up. | Serializes choice, requests cleanup; Payments still proves cancel/reversal. |
| Crash post-release, pre-receipt | Inventory recovers `H1` result. | Resumes request — safe only because Inventory recognizes `H1`. |

**Author debate:** Richardson ([*Microservices Patterns* 2018](https://www.manning.com/books/microservices-patterns) [ch. 4](https://livebook.manning.com/book/microservices-patterns/chapter-4); [part 2](https://microservices.io/post/sagas/2019/08/04/developing-sagas-part-2.html), [part 3](https://microservices.io/post/sagas/2019/08/15/developing-sagas-part-3.html)) favors choreography for tiny credit checks, warning larger flows obscure control. Ruecker ([ch. 8 pp. 150–153](https://f.hubspotusercontent10.net/hubfs/4513465/Campaigns/Practical%20Process%20Automation/FINALPracticalProcessAutomation_Camunda%5B1%5D.pdf#page=170), [pp. 169–172](https://f.hubspotusercontent10.net/hubfs/4513465/Campaigns/Practical%20Process%20Automation/FINALPracticalProcessAutomation_Camunda%5B1%5D.pdf#page=189)) shows reordering picking pre-payment edits three subscriptions and mixes commands with events. [Fowler (2017)](https://martinfowler.com/articles/201701-event-driven.html) warns against disguised commands; [Hohpe](https://www.enterpriseintegrationpatterns.com/ramblings/eventdriven_coupling.html) credits pub-sub for listener freedom. Adding receipt listeners breaks nothing; mandatory fraud clearance shifts payment preconditions and recovery (no universal step count). [Netflix Conductor](https://netflixtechblog.com/netflix-conductor-a-microservices-orchestrator-2e8d4771bf40) solved title-prep visibility via a decision service; [Airbnb Skipper](https://airbnb.tech/infrastructure/skipper-building-airbnbs-embedded-workflow-engine/) embeds orchestration inside host services without a central runtime while noting the execute-vs-record crash window.

## Production accounts

| System & source | Observed mechanism / metric | Transferable boundary / limit |
| --- | --- | --- |
| **LEGO** (Brisals & Poccia [2019 s.23](https://d1.awsstatic.com/events/reinvent/2019/REPEAT_1_The_serverless_journey_of_shop.LEGO.com_SVS320-R1.pdf#page=23), [2020 s.27–29](https://d1.awsstatic.com/events/reinvent/2020/How_LEGO.com_accelerates_innovation_with_Serverless_SVS302.pdf#page=27); Hedger [Oct 2022](https://slides.com/lh4/pioneering-serverless)) | 2019 queue->processor->status view (same completion label for auth + fulfillment); 2020 Checkout/Payment/Order/Shipping events + internal Order workflow (parallel steps + rollback); 2022 still polled auth (push = future). | Inter-service events coexist with local Order recovery; status view != downstream proof; omits rollout sequence, universal push, late-charge policy. |
| **GrabUnlimited** (Parreno & Leo [2024 figs. 4, 7–8](https://engineering.grab.com/turbocharging-grabunlimited-with-temporal)) | SQS workers drove Membership (charge, reward, activation). Renewal outlived `5m` lock and raced cancel; retrying whole handler post-2nd-award failure minted a fresh key, duplicating 1st award despite Reward idempotency. Replacement saved per-step keys/progress and serialized cancel vs. renewal. | One incoming ID cannot track partial multi-remote effects; lock expiry proves neither stopped work nor safe release. Omits trace, Reward retention, lost payment-reply recovery. |
| **MADE.com** (Percival & Gregory [Mar 2020](https://www.oreilly.com/library/view/architecture-patterns-with/9781492052197/), [preface](https://www.cosmicpython.com/book/preface), [epilogue](https://www.cosmicpython.com/book/epilogue_1_how_to_get_there_from_here)) | Fulfillment emitted batch creation; Availability tracked stock + depletion; Storefront delisted items without a coordinator. | Autonomous reactions fit catalog visibility; observing stock grants no exclusive unit hold. |
| **DoorDash** (Wei, Sun & Dhawan [2021 steps 1–7](https://careersatdoordash.com/blog/building-a-more-reliable-checkout-service-with-kotlin/)) | Order service validated stock, saved order, published submission; subscriber ran workflow calling back into Order state machine to drive payment/delivery and cancel fatal errors; client polled Orders. | Event-triggered orchestration inside an existing service; notes post-charge delivery failure needs refund, omits unanswered-charge proof. |
| **Monzo** (Chatfield & Lawson [Aug 2024](https://monzo.com/blog/tolerating-full-cloud-outages-with-monzo-stand-in), Espinosa & Moore [stand-in](https://monzo.com/blog/processing-payments-in-monzo-stand-in), van Oorschot [Feb 2022](https://monzo.com/blog/2022/02/08/processing-payments-safely-at-scale)) | Backup approved payments + logged advice during Aug 2024 outage; primary applied and correlated returning txs across reordered messages; card-network reversal supplies undo (illustrative); 2022 listeners/checks + daily settlement recon + documented resolutions. | Separates decision, monitoring, reconciliation; representation correlation avoids double counting, yet daily totals cannot settle individual `P1`. |

## When to simplify

* **One local tx:** Single owner commits all effects; intermediate states unacceptable.
* **One durable request + recon:** Single external provider effect.
* **Choreography:** Stable decisions, self-repairing owners, business tolerates hold cost/delay.
* **Explicit sequence owner:** Shared deadlines or changing ordering/compensation edit multiple services together (observers still subscribe).

For the last seat, ask who proves resale is safe: if nobody can and waiting is unaffordable, change the promise or provider contract — moving the timer to a coordinator changes nothing.
