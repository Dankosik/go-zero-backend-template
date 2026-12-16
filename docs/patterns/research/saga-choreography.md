# Saga choreography

Architectural study · 2026-12-16

[Pattern catalog](../README.md) · [Shop checkout](../../../services/README.md) · [Proposed event contracts](../../../api/events/README.md)

**How do autonomous participants converge without a central workflow owner?** Each participant records what it owes, acts on evidence from the owner of the previous decision and publishes what it has done. The rules must agree on which outcomes can coexist and who will investigate a missing result.

Consider the last seat on a flight. A buyer pays, but the reply disappears. If the airline releases the seat on timeout, a second buyer can take it before the first receipt arrives. Every local transaction could have committed correctly.

For this study the seller promises that a confirmed purchase has one payment and one allocated seat. A cancelled purchase leaves neither an outstanding charge nor a hold. **A timeout justifies investigation. Releasing the seat requires evidence that the payment obligation is closed.** That promise can cost the seller a sale while the outcome is unknown.

## What changed since the original saga

Hector Garcia-Molina and Kenneth Salem wanted to reduce the blocking and aborts caused by long transactions. Their flight bookings can commit separately, allowing other work between bookings. In the basic sequential model, either all steps finish or the committed prefix is compensated in reverse order. A compensation is a new transaction that corrects a business effect. Cancel the specific booking. Restoring the previous seat count could erase somebody else's booking. Other transactions may already have acted on the intermediate result. [*Sagas*, SIGMOD 1987, pp. 249–251](https://www.cs.cornell.edu/andru/cs711/2002fa/reading/sagas.pdf#page=1)

The paper describes a centralized database design. Its saga execution component and transaction manager share a recovery log. In the authors' abort example, the transaction manager rolls back the third step **before** the saga compensates the second and first. Recovery can also resume forward work from a saved point. The authors discuss retaining the programs needed for recovery and repairing a compensator that repeatedly fails. [*Sagas*, pp. 252–255](https://www.cs.cornell.edu/andru/cs711/2002fa/reading/sagas.pdf#page=4)

The seller and payment provider have independent stores and no shared commit protocol. The following comparison explains what must replace those recovery facilities in an event-driven design.

| What the original execution component could establish | What independent participants must establish |
| --- | --- |
| Which steps committed and which are still due | Each owner records its decision and the obligation to publish it. The next owner records acceptance and any unfinished work together. |
| That the current transaction aborted | Payments must find the external result or obtain cancellation that also prevents later execution. Its local log can prove only what it recorded. |
| Which compensation to invoke next | The participant responsible for each correction must recognize the evidence that permits it, even after repeated or reordered deliveries. |
| How to run an older compensation after restart | Independently deployed services must still understand the identities, terms and recovery rules of open purchases. |

Pat Helland puts uncertainty into the relationship between two owners. The warehouse remembers how much it promised each order while awaiting confirmation or cancellation. The database lock can end quickly while the business continues to withhold stock. [*Life beyond Distributed Transactions*, CIDR 2007, position paper, pp. 139–141](https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf#page=8)

## Who decides the next step

Both diagrams are hypothetical. In this model, one placement authorizes one purchase. Inventory owns exclusive holds. Payments owns collection and reconciliation. The provider alone determines what happened outside the seller. Orders owns the buyer's status. It waits for compatible facts from both services. The [planned shop](#where-the-shop-directs-recovery) makes a different choice for release.

Solid arrows are directed requests. Dashed arrows carry published facts or labeled provider replies. Two deliveries of the same fact can arrive independently. The transport delivers messages and has no authority over the purchase.

```mermaid
sequenceDiagram
    participant B as Buyer
    participant O as Orders
    participant I as Inventory
    participant P as Payments
    participant X as Provider
    B->>O: Place order
    Note over O: Order pending
    O-->>I: Order placed
    Note over I: Hold one unit
    I-->>P: Stock reserved
    Note over P: Record intent
    P->>X: Charge for this hold
    X-->>P: Reply with final result
    alt Success
        P-->>I: Payment secured
        P-->>O: Payment secured
        Note over I: Commit sale
        I-->>O: Reservation confirmed
        Note over O: Confirm order
    else Definitive refusal
        P-->>I: Payment refused
        P-->>O: Payment refused
        Note over I: Release hold
        I-->>O: Reservation released
        Note over O: Cancel order
    end
```

**Success.** Orders records placement A and the agreed terms. Inventory checks capacity and grants hold H1 in one decision. A competing placement for the last seat receives a rejection and ends before payment. Payments accepts H1, records payment P1 and requests the charge. Once it verifies success and accepts the payment for this purchase, it publishes “payment secured.” Inventory commits H1 to the sale. Orders confirms when it has both matching facts, whichever arrives first.

**Definitive refusal.** The provider establishes that P1 failed and no outstanding attempt can still succeed. Payments closes P1 as refused. Orders can show cancellation in progress. Inventory releases H1 and publishes the result. Orders closes the cancellation only after both facts arrive. There is no charge to reverse.

### Where the shop directs recovery

“Stock reserved” states what Inventory committed. Payments owns the policy for reacting to it. “Charge this amount” asks the provider to act. A message called “release requested” also directs work if its sender expects a particular owner to execute or refuse a release. Publishing a request on a shared channel leaves its intent intact. See Gregor Hohpe and Bobby Woolf, [*Enterprise Integration Patterns*, 1st ed., Addison-Wesley, 2003](https://www.informit.com/store/enterprise-integration-patterns-designing-building-9780321200686), ch. 5, [“Command Message”](https://www.informit.com/articles/article.aspx?p=1398616) and [“Event Message”](https://www.informit.com/articles/article.aspx?p=1398616&seqNum=3).

**Take Orders offline just after it publishes placement.** In the model above, Payments and Inventory can still settle the reservation. The buyer's status will lag. In the [shop's proposed flow](../../../services/README.md#two-independent-milestones), a definitive failure goes to Orders. Orders requests release and waits for Inventory. Without Orders, that branch stalls. Orders coordinates compensation even though reservation and payment start from facts.

On success the [shop contracts](../../../api/events/README.md) show Orders confirming after payment. They leave the final disposition of Inventory's hold unspecified. This study adds a reservation confirmation fact so that the reader can tell when Inventory has finished. The shop remains a design proposal.

## What makes a release safe

### Match the obligation

| Identity | Decision it protects |
| --- | --- |
| Placement A and hold H1 | Inventory can act on exactly the claim it granted. A later hold H2 on the same order or seat is a different claim. |
| Payment P1 and the provider reference | Payments binds one operation to H1, the buyer, amount and currency before dispatch. It needs a reference it can use even if the first reply never arrives. |
| Reversal R1 linked to P1 | A corrective action can itself lose a reply. Its retry must recover the same reversal. |
| Publication and cause | A recipient can recognize redelivery and trace the decision behind it. Distinct messages can still request the same business effect. |

[Hohpe and Woolf, ch. 5, “Correlation Identifier”](https://www.informit.com/articles/article.aspx?p=1398616&seqNum=6) match a reply to the request that elicited it. A business operation can span several requests. Conversely, split payments can share one order number, as Bernd Ruecker illustrates in [*Practical Process Automation*, 1st ed., O'Reilly, 2021, ch. 9, p. 177](https://f.hubspotusercontent10.net/hubfs/4513465/Campaigns/Practical%20Process%20Automation/FINALPracticalProcessAutomation_Camunda%5B1%5D.pdf#page=197).

### A successful charge with no answer

| What happened | Provider | Payments | Inventory and buyer |
| --- | --- | --- | --- |
| Dispatch begins | No charge yet | P1 recorded, work outstanding | H1 held, order pending |
| Reply disappears after execution | P1 charged | No conclusive response | H1 held, order pending |
| Deadline passes | Still charged | Marks P1 for investigation and reports the delay | H1 stays held. Orders can show payment under review. |
| Inquiry by the original reference finds P1 | Confirms charge | Publishes payment secured | Inventory confirms H1. Orders completes after both facts arrive. |

Suppose instead the request went missing. Until inquiry, every local observation is identical. Releasing on silence sells a paid seat in the first history. Confirming on silence gives away an unpaid one in the second. Andrew Birrell and Bruce Nelson identify the same ambiguity in the failure contract of their remote calls in [*Implementing Remote Procedure Calls*, Xerox PARC, 1983, pp. 11–13](https://bitsavers.trailing-edge.com/pdf/xerox/parc/techReports/CSL-83-7_Implementing_Remote_Procedure_Calls.pdf#page=13).

| Evidence available to Payments for P1 | Permitted action under this promise |
| --- | --- |
| Final refusal, or effective cancellation ruling out any later charge | Publish the definitive outcome. Inventory may release the matching active hold. |
| Timeout, accepted cancellation request, or an empty lookup while execution is still possible | Keep H1. Reconcile P1. Retry collection only if still wanted and the provider still guarantees duplicate suppression for P1. |
| Charge verified | Complete the sale if still authorized. If withdrawal won, establish whether a reversal is due. |
| Final reversal, no remaining charge and no further collection possible | Publish that outcome. Inventory may release H1. |
| Provider can no longer resolve P1 | Keep the case open and escalate. A policy allowing resale now must fund a replacement or refund if the original buyer later proves payment. |

### Late success during compensation

A genuine terminal refusal and a valid success for P1 would contradict each other. To create a race without breaking that assumption, give the buyer an independent reason to stop. In this extension the buyer may ask Payments to withdraw a still unresolved P1. Payments serializes withdrawal against accepting the charge for checkout.

```mermaid
sequenceDiagram
    participant B as Buyer
    participant P as Payments
    participant X as Provider
    participant I as Inventory
    Note over P,X: P1 charged, reply lost
    B->>P: Withdraw pending payment P1
    Note over P: Withdrawal wins
    P->>X: Try to cancel P1
    X-->>P: Late evidence that P1 succeeded
    Note over P,I: H1 stays held during reconciliation
    P->>X: Check charge and cancellation
    X-->>P: Charged, cancellation failed
    P->>X: Reverse P1 using reversal R1
    X-->>P: Final reversal confirmed
    P-->>I: Payment reversed for H1
    Note over I: Release H1 once
```

Here the late success establishes a debt to the buyer. Payments records the charge and pursues reversal. It withholds “payment secured” because withdrawal won. If cancellation already neutralized P1, a second refund would be an error. If the reversal reply disappears, Payments reconciles R1. Orders still waits for both the payment outcome and release.

If Payments had already committed “payment secured,” even with publication delayed, withdrawal would be too late under this policy. Finish confirmation and handle a return as a new business operation. A historical receipt arriving after a verified reversal cannot reopen the sale. A receipt contradicting a definitive refusal requires investigation against provider history.

**Remove the guard.** Suppose a timer can independently order release. If confirmation reaches Inventory first, Inventory must reject the stale release. If release wins and another buyer obtains H2, a late confirmation for H1 cannot take H2 away. Stop automatic fulfillment, flag the conflicting histories and arrange a replacement or verified refund. Serializing the two writes protects capacity while still leaving a paid buyer without a seat. Ruecker discusses the limits of reversing shipped goods and the provider guarantees needed for payment cleanup in [ch. 9, pp. 187–193](https://f.hubspotusercontent10.net/hubfs/4513465/Campaigns/Practical%20Process%20Automation/FINALPracticalProcessAutomation_Camunda%5B1%5D.pdf#page=207).

### Repeated release and early cancellation

**Repeated release.** Inventory releases H1 and crashes before acknowledging the refusal. Another buyer takes the seat under H2. Redelivery of the refusal, a separately published copy and a repeated release request must all find H1 already released. Recover the recorded result. Available capacity stays at zero. Filtering duplicate messages alone misses the separately published copy.

**Cancellation before placement.** Can a refusal for H1 arrive before Inventory creates H1? With intact local history, no. Payments could start only after Inventory committed that hold. A missing H1 here suggests a gap, a bad reference or a restore. Retain the evidence and reconcile before changing capacity.

Now allow Orders to accept a cancellation for placement A independently of reservation. It can reach Inventory before the placement message. Dropping it because no hold exists lets the delayed placement create an orphan. Inventory can record that A was cancelled, change no stock and decline the late placement. Retain that decision through the replay window. If the hold already exists, payment may be in flight and the evidence rules above apply.

Caitie McCaffrey asks for booking and cancellation to yield the same result in either order in [*Distributed Sagas*, 2017, slides 49–58](https://speakerdeck.com/caitiem20/distributed-sagas-a-protocol-for-coordinating-microservices). Remembering an early cancellation achieves that for one placement. It cannot make a late sale commute with reallocating scarce capacity. A revision check can exclude an older writer only where the recipient enforces it. An Inventory check cannot stop an external charge. See [Martin Kleppmann on fencing](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html#making-the-lock-safe-with-fencing).

## What must remain true

**Isolation.** A second buyer can be turned away while H1 is held even if the first buyer later cancels. That lost sale survives compensation. A late approval can overwrite cancellation if both update the order unconditionally. Treat pending as a business state, guard every competing transition, and decide which terms the hold freezes. Rechecking a mutable price only after charging can leave a paid order that no longer qualifies. See [Chris Richardson's semantic lock example](https://microservices.io/post/microservices/2019/07/09/developing-sagas-part-1.html).

**The point of no return.** Heiko Schuldt and colleagues distinguish compensatable activities, irreversible pivots and activities guaranteed to succeed after finitely many attempts. The last property is stronger than permission to retry. [*Atomicity and Isolation for Transactional Processes*, 2002, pp. 7–8](https://people.inf.ethz.ch/alonso/PAPERS/schuldt-etal-TODS.pdf#page=7)

In this model a reservation can be released. A charge is a pivot only if the business has no acceptable way to compensate it. If the seller promises to finish after an irreversible effect, keep both the seat and the terms available for confirmation. A hold alone is insufficient if eligibility can still fail. A reversible payment authorization can move the decision later, provided its validity covers the wait and a failed final collection still has an owner.

**Safety.** Inventory grants the unit once and makes confirmation and release mutually exclusive for that hold. Payments and the provider limit the purchase to one charge. Payments publishes one final disposition backed by provider evidence. Orders accepts only matching outcomes for the current placement from their authoritative producers. With these conditions, reversing delivery order can delay completion without changing the result.

**Progress.** Each local decision must survive with its [publication obligation](transactional-outbox.md). Each recipient must [remember acceptance](transactional-inbox.md) with its effect or outstanding work. The [external operation](request-idempotency.md#when-the-payment-provider-has-already-acted) needs separate recovery. Preserve old identities and compensation rules while earlier purchases can return. If that history expires, send ambiguous replays for review. Progress also requires participants to recover, delayed work to get a turn and definitive evidence or an authorized remedy to become available. An unresolved hold can otherwise last indefinitely.

### Who notices silence

The buyer reads Orders. An operations view follows accepted placements from Orders' durable records, including those whose first publication never arrived. Watching the event stream alone would miss those entirely. The view tracks the age of the next expected outcome. It can lag, so the responsible owner checks authoritative state before repair.

| Missing result | Who notices | Who can move it forward |
| --- | --- | --- |
| Reservation decision | Orders checks overdue placements. | Orders recovers an unpublished placement or Inventory resumes its original decision. |
| Payment result | Inventory flags an aging hold. Payments checks unresolved intents. | Payments determines whether it accepted the work and reconciles P1 with the provider. |
| Release after refusal | Orders flags an incomplete cancellation. | Inventory checks H1 and finishes the release or republishes its recorded result. |
| A conclusive answer after conflicting receipts | Payments escalates with references and attempted remedies. | Operations obtains external evidence or authorizes a remedy. Each owner records its part of the resolution. |

A monitor that raises an alarm observes the process. A monitor that chooses between confirmation and release and instructs the next participant coordinates that branch. A participant checking its own unfinished work can do so without taking over the sequence. See Hohpe and Woolf, ch. 7, [“Process Manager,” authors' online excerpt](https://www.enterpriseintegrationpatterns.com/patterns/messaging/ProcessManager.html).

## Where the authors differ

Richardson's [*Microservices Patterns*, 1st ed., Manning, 2018](https://www.manning.com/books/microservices-patterns), [ch. 4, “Managing transactions with sagas”](https://livebook.manning.com/book/microservices-patterns/chapter-4), treats coordination and isolation separately. I inspected the publisher's chapter preview. His [coordination article](https://microservices.io/post/sagas/2019/08/04/developing-sagas-part-2.html) and [worked choreography](https://microservices.io/post/sagas/2019/08/15/developing-sagas-part-3.html) supply the detailed example. Orders opens a pending order, Customers decides whether to reserve credit, and Orders acts on the result. He finds this small exchange straightforward and warns that distributing a larger flow makes it hard to understand.

Ruecker changes the question. Who must change if picking must precede payment? In his example three subscriptions change, including the one that starts shipping. He acknowledges that other subscriptions can reduce the disruption. He assigns responsibility separately for each interaction and allows a service to direct part of the process while collaborating through events elsewhere. [*Practical Process Automation*, 1st ed., ch. 8, pp. 150–153](https://f.hubspotusercontent10.net/hubfs/4513465/Campaigns/Practical%20Process%20Automation/FINALPracticalProcessAutomation_Camunda%5B1%5D.pdf#page=170) and [pp. 169–172](https://f.hubspotusercontent10.net/hubfs/4513465/Campaigns/Practical%20Process%20Automation/FINALPracticalProcessAutomation_Camunda%5B1%5D.pdf#page=189)

**Which dependency disappears?** [Martin Fowler](https://martinfowler.com/articles/201701-event-driven.html) warns that a sender expecting a particular action can disguise a command as a notification. [Gregor Hohpe](https://www.enterpriseintegrationpatterns.com/ramblings/eventdriven_coupling.html) attributes much of the freedom to add listeners to the publish-subscribe channel itself. These arguments explain why Richardson's stable credit decision and Ruecker's changing fulfillment sequence lead to different preferences. Adding a receipt subscriber leaves existing decisions alone. Making fraud clearance mandatory before collection changes when Payments may act and who handles a missing result. Neither example establishes a universal step count.

## What production accounts establish

The accounts below describe different systems. None reports the entire last-seat race. The examples distinguish who can decide, who can observe and who can merely deliver work.

### LEGO showed three different views of checkout

**Reported.** Sheen Brisals and Danilo Poccia's [2019 shop presentation, slide 23](https://d1.awsstatic.com/events/reinvent/2019/REPEAT_1_The_serverless_journey_of_shop.LEGO.com_SVS320-R1.pdf#page=23) shows submission returning an order number. A queue feeds an order processor that contacts payment providers and the commerce platform and updates a separate status view. The shop polls that view. It shows the same completion label for payment authorization and handoff to fulfillment.

Their [2020 presentation, slides 27–29](https://d1.awsstatic.com/events/reinvent/2020/How_LEGO.com_accelerates_innovation_with_Serverless_SVS302.pdf#page=27) shows a more detailed division of responsibility.

* Checkout publishes submission. Payment receives submission and cancellation and publishes payment outcomes.
* Order receives payment authorization and publishes confirmation or cancellation. Shipping receives confirmation.
* Inside Order, a workflow runs parallel activities, combines results and chooses whether to roll back.

**What can be inferred.** The exchange between services distributes decisions. Order still directs its own recovery. The status view answers a narrower question for the buyer. It cannot prove which downstream actions finished. A queue that controls how fast orders reach another system does not, by itself, decide their fate.

**Evidence limit.** In [Luke Hedger's October 2022 LEGO presentation](https://slides.com/lh4/pioneering-serverless), the current flow asks whether payment is authorized. The push alternative is labeled as future work. These are design snapshots with different scopes. They do not establish a rollout sequence, universal use of push delivery or the policy for a late charge.

### Grab traced a duplicate award to the retry boundary

**Reported.** In [GrabUnlimited, figures 4 and 7–8, 2024](https://engineering.grab.com/turbocharging-grabunlimited-with-temporal), Michel Parreno and Theodore Felix Leo describe how Membership workers advanced a state machine through charge, reward and activation. A renewal could outlive its five-minute lock and overlap cancellation. The authors also describe duplicate benefits. In their example, the first award succeeds and the second fails. Retrying the whole handler generates a new identity and repeats the first award. The replacement keeps separate award identities and resumes the failed step.

**What transfers.** Membership already owned the sequence. The queue dispatched its work. The example explains why repeating a release must target H1 even after a worker restarts, and why an expired lock cannot establish that an earlier operation stopped. The report concerns duplicate benefits. It leaves recovery from a lost payment response open.

### MADE.com let the storefront decide what to offer

**Reported.** Harry Percival and Bob Gregory describe a production migration in [*Architecture Patterns with Python*, O'Reilly, March 2020 edition](https://www.oreilly.com/library/view/architecture-patterns-with/9781492052197/), [preface](https://www.cosmicpython.com/book/preface) and [epilogue, “Carving Out a Microservice to Replace a Domain”](https://www.cosmicpython.com/book/epilogue_1_how_to_get_there_from_here). Fulfillment published batch creation. Availability maintained a running stock total from events and announced depletion. The storefront could then take an item off sale.

**What transfers.** Availability decides when stock runs out. The storefront owns what to offer. The published chain shows no component directing both steps. It demonstrates autonomous reactions. Observing availability still gives a buyer no exclusive claim on a unit.

### DoorDash put the decision back in Orders

**Reported.** [Yimin Wei, Zhengli Sun and Amiraj Dhawan, 2021, checkout architecture, steps 1–7](https://careersatdoordash.com/blog/building-a-more-reliable-checkout-service-with-kotlin/) describe an order service that validated availability, saved an order and announced submission. A subscriber started a workflow that called back into the order service. Its state machine invoked payment and delivery services and handled fatal errors by cancelling effects. The workflow retried processing. The client polled Orders.

**What transfers.** An event starts the flow, but the order state machine chooses the next action. That is orchestration within an existing service. The authors explain why failure to create a delivery after a charge would require a refund. They leave the evidence for resolving an unanswered charge unspecified.

### Monzo separated deciding from checking

**Reported.** [Daniel Chatfield and Andrew Lawson](https://monzo.com/blog/tolerating-full-cloud-outages-with-monzo-stand-in) describe using Monzo's backup platform during an August 2024 outage. It could approve a payment and record an advice message. The primary platform applied the decision. When a matching transaction flowed back, the backup correlated the two representations to avoid double counting.

[Emma Espinosa and Sharan Moore](https://monzo.com/blog/processing-payments-in-monzo-stand-in) explain how the system combines both histories despite reordered messages. Their example pairs a terminal disconnect with a subsequent reversal request from the card network. That request supplies a separate instruction to undo the payment. They present this as a possible lifecycle, without attributing it to the outage.

In a [separate 2022 account](https://monzo.com/blog/2022/02/08/processing-payments-safely-at-scale), Joost van Oorschot describes event listeners and data checks that flag invalid or overdue states, daily reconciliation against settlement and engineers documenting how they resolved discrepancies.

**What transfers.** The backup makes an approval decision. Reconciliation combines evidence. Monitoring can detect unfinished work without directing it. Matching two representations prevents double counting in that view. Agreement of daily totals alone cannot settle the fate of P1.

## Put a coordinator through the same failures

Keep the same provider contract and participant guarantees. Give a durable coordinator the sequence, deadlines, outstanding requests and recovery decisions. Each participant still owns its effects.

| History | Choreography in this study | Orchestration under the same conditions |
| --- | --- | --- |
| Success | Inventory reacts to payment. Orders joins the results. | The coordinator requests reservation, then payment, then confirmation and waits for each result. |
| Definitive refusal | Inventory acts on the refusal. Orders waits for release. | The coordinator records that release is due, requests it and waits for evidence of completion. |
| Charge succeeded, reply lost | Payments reconciles P1 while H1 remains held. | A timer identifies the unanswered step. The coordinator asks Payments to resolve P1. Its own history cannot prove what the provider did. |
| Withdrawal races with success | Payments serializes the competing decisions and resolves the external effect. | The coordinator can serialize the workflow choice and request cleanup. Payments must still establish whether cancellation or reversal took effect. |
| Crash after release, before receipt | Inventory recovers the result for H1. | The coordinator resumes its outstanding request. Repeating it is safe only because Inventory recognizes H1. |

**Visibility and ownership.** [Netflix's Content Platform team](https://netflixtechblog.com/netflix-conductor-a-microservices-orchestrator-2e8d4771bf40) reported difficulty determining what remained to prepare a title. Its replacement decision service combined the workflow definition and current state to schedule the next tasks. That is a reason to make the sequence explicit. It need not create a company-wide runtime dependency. [Airbnb's Ricardo Gamba and Andriy Sergiyenko](https://airbnb.tech/infrastructure/skipper-building-airbnbs-embedded-workflow-engine/) describe orchestration within the host service. They also identify the remaining crash window between executing an action and recording its result.

## When to simplify

* **One local transaction** fits when one owner can commit all required effects and intermediate states would be unacceptable.
* **One durable request and reconciliation** can suffice when the only independent effect is a single provider operation.
* **Choreography** fits stable decisions whose owners can recognize and repair their outstanding work. The business must tolerate the delay and cost of keeping scarce capacity reserved.
* **An explicit sequence owner** earns its place when a shared deadline, changes to ordering or compensation policy repeatedly force several participants to change together. Independent observers can still subscribe to outcomes.

For the last seat, ask who can prove that selling it again is safe. If nobody can obtain that proof and the seller cannot afford to wait, the business promise or the provider agreement must change. Moving the timer to a coordinator leaves that constraint intact.
