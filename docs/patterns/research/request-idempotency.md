# Request idempotency

[Pattern catalog](../README.md) · [Service policy](../../../internal/platform/idempotency/README.md) · [Orders](../../../services/orders/README.md) · [Payments](../../../services/payments/README.md)

Architectural study · 2026-12-16

**The caller assigns one idempotency key to a logical operation and reuses it on every attempt.** The service that owns the effect binds the key to the authorized caller, the terms and the outcome in a decision every replica can recover.

Suppose a buyer submits a draft order for a day pass. No reply arrives. The request might never have arrived, the service might have rolled back, it might still be working, or the draft might already exist. Giving up can lose the order. Repeating the request as a new purchase can create two. Matching on content would also merge two independent orders for identical passes.

The order and payment histories below are hypothetical. They follow the [planned shop workflow](../../../services/README.md). The [current stateless operations](../../../api/foundation.md) need no request keys. Production contracts and engineering reports appear separately.

## What survives a retry

Andrew Birrell and Bruce Nelson used a call identifier to match replies and suppress retransmissions. In their protocol a normal return meant one invocation. A communication exception left the caller unsure whether there had been zero invocations or one. See [*Implementing Remote Procedure Calls*, Xerox PARC report CSL-83-7, 1983, pp. 11–13](https://bitsavers.trailing-edge.com/pdf/xerox/parc/techReports/CSL-83-7_Implementing_Remote_Procedure_Calls.pdf#page=13).

Remzi and Andrea Arpaci-Dusseau show how sequence numbers suppress duplicate messages after a lost acknowledgment in [*Operating Systems: Three Easy Pieces*, v1.10](https://pages.cs.wisc.edu/~remzi/OSTEP/), [ch. 48, “Distributed Systems,” §48.3](https://pages.cs.wisc.edu/~remzi/OSTEP/dist-intro.pdf#page=7). Saltzer, Reed and Clark identify the remaining problem in [*End-to-End Arguments in System Design*, 1984, p. 6](https://web.mit.edu/saltzer/www/publications/endtoend/endtoend.pdf#page=6). A restarted application can send a new message for the same unfinished purpose. Perfect transport would deliver both.

### Three promises a service can make

[RFC 9110 §9.2.2](https://www.rfc-editor.org/rfc/rfc9110.html#section-9.2.2) defines an idempotent method by the intended effect of repeating an identical request. Each attempt can have its own log entry and reply. Even identical status and body need not imply identical delivery metadata.

| Promise | After a successful creation whose reply was lost |
| --- | --- |
| Equivalent effect | There is still one draft. “Already exists” may leave the caller guessing who created it. |
| Equivalent outcome | This submission created draft 81. A reply can include its current state, even if it has since been cancelled. |
| Historical replay | The caller recovers the original ID and price snapshot. A separate inquiry establishes the current state. |

Some operations have the first property by construction. In [*Operating Systems: Three Easy Pieces*, ch. 49, “Sun’s Network File System,” §49.7](https://pages.cs.wisc.edu/~remzi/OSTEP/dist-nfs.pdf#page=9), writing the same bytes at the same offset twice leaves the same contents in the absence of another writer. The authors also describe a successful directory creation whose retry reports failure because the directory exists.

**Design judgment.** JJ Geewax favors [recovering the historical reply even after an edit](https://livebook.manning.com/book/api-design-patterns/chapter-26/39) in [*API Design Patterns*, Manning, June 2021 edition](https://www.manning.com/books/api-design-patterns), [ch. 26, “Request deduplication,” §§26.3.2–4](https://livebook.manning.com/book/api-design-patterns/chapter-26). Pat Helland gives the receiver’s reason to remember the reply in [*Life Beyond Distributed Transactions*, CIDR 2007, “Remembering Messages as State”](https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf#page=8). The receiver cannot know whether the sender saw it. [Google’s AIP-155](https://google.aip.dev/155#stale-success-responses) permits current state when preserving history is impractical.

The difference matters to the buyer. A price dispute needs the original terms. A traveler at the gate needs to know whether the pass is valid now. A service can answer both questions by separating the receipt from the live resource.

## One draft through two replicas

Every arrow in this sequence is illustrative. Time runs down. A and B are replicas of Orders. The rightmost lane belongs to Orders and represents the authoritative draft, replay decision and obligation to publish one draft event. K identifies the submission. Orders assigns the draft number.

~~~text
 Buyer       Retry agent       Replica A       Replica B        Orders state
   │─── draft K ─▶│                │               │                  │
   │              │──── first K ──▶│               │                  │
   │              │                │ authorize     │                  │
   │              │                │──────────── decide K ───────────▶│ commit once
   │              │                │◀──────── draft 81 saved ─────────│
   │              │×─ lost reply ──│               │                  │
   │              │─────── same K and input ──────▶│                  │
   │              │                │               │ authorize        │
   │              │                │               │──── decide K ───▶│ match
   │              │                │               │◀─── draft 81 ────│
   │              │◀─────── draft 81 saved ────────│                  │
   │◀─ draft 81 ──│                │               │                  │
~~~

1. **Name the intent.** The buyer’s application saves K with the intended purchase before sending. A second click for that submission or recovery after a restart reuses K. A deliberate second purchase gets a new key. The intermediary preserves caller identity, K and the agreed input. It acts as a client that knows this operation’s retry contract. [RFC 9110 §9.2.2](https://www.rfc-editor.org/rfc/rfc9110.html#section-9.2.2) forbids a proxy from automatically retrying a non-idempotent request.
2. **Establish authority.** Orders authenticates the caller and checks current permission on every attempt. It recognizes K within the merchant, buyer and action. Renewing a credential preserves that identity. Creating a draft and placing it are separate actions.
3. **Decide once.** A finds no prior decision and checks the offer with Catalog. In one indivisible commit Orders creates draft 81, binds K and the agreed input to its saved snapshot and records the publication obligation. Normally A returns the snapshot through the agent and the interaction ends.
4. **Recover the missing reply.** At the loss marked ×, A has already committed. B checks permission and matches the input against the retained decision. It returns the original snapshot even if Catalog is now offline or the price has changed. It creates no second draft or event.

The owner can also supply the identity in advance. Mark Nottingham’s [2005 *POST Once Exactly* proposal, §§2–3](https://datatracker.ietf.org/doc/html/draft-nottingham-http-poe-00) describes a single-use resource whose result can be read after a lost reply. The draft expired. The design illustrates the trade-off between obtaining a handle first and choosing a key locally. A handle delivered only in the missing success reply cannot help recover that reply.

### Whose key and which input

**Scope controls who can recover.** Buyer scope isolates unrelated people in one merchant account. An account-wide operation may instead allow another authorized worker to take over. If the owner includes that worker’s personal identity in the key, failover can turn a retry into a new operation. Choose the business principal that survives legitimate handoff and authorize the acting principal separately.

**Equality controls what can be recovered.** A [request fingerprint](https://livebook.manning.com/book/api-design-patterns/chapter-26/45) checks the terms attached to K. In this example they include product, date, quantity, amount and currency. Ignore delivery details such as tracing IDs. Preserve the difference between a missing price and an explicit zero. Using the fingerprint itself as identity would merge independent drafts and turn a changed price into a new submission.

Both versions in a rolling upgrade must agree on these distinctions. A new default can change the meaning of an omitted field. Keep enough of the original interpretation to compare a retry and return the promised snapshot. Retaining entire replies also extends the lifetime of sensitive data. Store only what the promise requires.

### Where concurrent attempts meet

Suppose B starts while A is checking the offer. Both may see a miss and perform preliminary checks. **Only one can commit against an unused scoped key.** This conditional commit is the instant acceptance takes effect, the *linearization point* in [Herlihy and Wing’s terminology, §1.2](https://www.cs.columbia.edu/~wing/publications/HerlihyWing90.pdf#page=2). The loser compares its input with the winner’s binding. The first arrival at the intermediary can lose this race.

Saving success first risks a receipt without a draft. Saving the draft first risks a real order that B cannot recognize. A lock on A cannot exclude B. A stale read may guide preliminary work, but a stale miss must never authorize the effect. The final decision must resolve competing attempts against the same history.

Collin Lee and colleagues address this in [*Implementing Linearizability at Large Scale and Low Latency*, SOSP 2015, §§2–4](https://web.stanford.edu/~ouster/cgi-bin/papers/rifl.pdf#page=3). Their RIFL protocol makes a completion record durable with the mutation and moves it with the object. A retry can still find the decision after ownership changes.

### What a repeat can reveal

The table gives policy choices for this model. Orders checks current authority before exposing any saved result, pending status or conflict, following the disclosure rationale in [Google’s AIP-211](https://google.aip.dev/211).

| Evidence at the owner | Response and next step |
| --- | --- |
| Same key, different terms | Reject the conflict. Keep the original binding private and unchanged. Resolve the first submission before issuing a correction. |
| Matching attempt still running | Wait within a short budget or report pending. Waiting uses service capacity. Immediate rejection shifts backoff to the caller. |
| Rejection before admission, or confirmed rollback with no external action | No completed effect to replay. Resolve the cause and retry the unchanged intent where the contract permits. |
| Recorded final business refusal | Return that refusal. Later availability cannot silently turn it into a purchase. |
| Replica A lost confirmation of its own commit | Resolve K through the same authority. If it is unavailable, report uncertainty and suspend competing work for K. |
| Permission narrowed since acceptance | Withhold the receipt if current access is insufficient. Denial says nothing about whether the earlier purchase succeeded. |
| History may have expired | Stop blind resubmission. Reconcile with the owner before risking a new effect. |

The [IETF Idempotency-Key Internet-Draft, revision 09, §§2.4–2.7](https://www.ietf.org/archive/id/draft-ietf-httpapi-idempotency-key-header-09.txt) makes fingerprinting optional and recommends distinct errors for changed input and overlapping execution. This is a [proposal](https://datatracker.ietf.org/doc/draft-ietf-httpapi-idempotency-key-header/). Existing services can use one conflict status for both. The client needs to know whether waiting could help.

## When the payment provider has already acted

**Hypothetical continuation.** Saving a draft does not collect money. Later the buyer places the order and stock is reserved. Payments records a payment intent and the obligation to contact its provider together. Otherwise a crash after local acceptance could silently lose the work. Payments saves a separate reference P for this charge. Repeat deliveries of the same reservation lead back to that intent.

~~~text
Payments worker A         Payments state            Provider
        │── record intent P ─────▶│                     │
        │────────────────── collect P ─────────────────▶│ charge succeeds
        │×───────────────── reply lost ─────────────────│
        │ stops                   │ P unresolved        │ P succeeded
                                  │                     │
Payments worker B                 │                     │
        │── recover P ───────────▶│                     │
        │◀─ outcome unknown ──────│                     │
        │────────────── ask about P ───────────────────▶│
        │◀───────────── P succeeded ────────────────────│
        │── confirm P once ──────▶│                     │
~~~

This second sequence assumes an authoritative provider inquiry by P. At recovery, the local state also fits a crash *before* A sent anything. Replaying draft 81 settles neither history. The provider owns the missing fact.

* **Confirmed success** closes the existing obligation. A callback racing the inquiry must converge on the same recorded outcome and follow-up event. Contradictory evidence needs investigation.
* **No answer** permits another submission only under the provider’s continuing protection for P. A local timeout cannot renew that protection. If it has expired, preserve the unresolved intent and reconcile against provider records or escalate for review.
* **No matching record** may reflect a stale read. Even a current read can occur before A’s delayed request arrives. Starting an unprotected replacement requires evidence that the earlier effect did not happen **and can no longer happen**.

If the provider can neither identify repeats nor establish an outcome, automatic recovery cannot guarantee both completion and a single charge. Declaring failure could release stock for a paid order. A refund is a new operation with its own identity.

### What a takeover can guarantee

The short draft commit needs no separately recorded lease. Longer work may leave a durable pending claim when the worker dies. An expiring lease lets B start recovery. A might merely have paused. In [Martin Kleppmann’s fencing example](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html), the resource rejects an old writer after observing a newer grant. Payments can similarly reject A’s late completion by checking current ownership at commit.

The worker’s authority changes on takeover. **The charge identity P must stay the same.** A fresh P for worker B could collect money again. A local ownership check cannot recall a request already sent to a provider. The provider must recognize P or supply decisive evidence.

## What production systems promise and report

### Why the same error leads to different decisions

**Public contracts.** A lost reply after success and an explicit internal server error (HTTP 500) call for different questions. Did execution start? Could part of it have survived? Can the owner safely finish it?

| Service | What a matching retry does | Protection window |
| --- | --- | --- |
| [Stripe API v1](https://docs.stripe.com/api/idempotent_requests) | Returns the first saved status and body, including a 500. Changed parameters cause an error. Validation failures and conflicts before execution save no result for that attempt. | Keys can be removed once at least 24 hours old. Reuse after removal starts a new request. |
| [Stripe API v2](https://docs.stripe.com/api-v2-overview#idempotency) | Preserves successful work. It can retry failed or partially failed work and return an updated reply, or explain why completion is impossible. | Same key, API and account or sandbox, within 30 days. |
| [Crunchy Bridge](https://docs.crunchybridge.com/api-concepts/idempotency) | Replays a completed creation. A 500 is transient and the same key prompts another attempt. Overlap and changed input both yield a conflict. | After one hour the same key starts a fresh request. |

**First-hand explanation.** [Brandur Leach’s 2017 Stripe article](https://stripe.com/blog/idempotency) distinguishes a missed request, interrupted work and a lost success reply. In his [2021 comparison of both services](https://brandur.org/fragments/idempotency-keys-crunchy), he recalls that Stripe could not tell whether executing again after a 500 was safe. At Crunchy Bridge his team relied on a transaction covering the API action and assumed the failure was retryable. The difference is what each owner believes can survive failure.

**Recovery.** [Stripe’s v1 guidance](https://docs.stripe.com/error-low-level#server-errors) says incident recovery may create objects and send notifications while the saved 500 stays unchanged. A merchant can match a notification to a local purchase reference, inspect the request and retrieve the object. If uncertainty persists beyond the [24-hour retry window](https://docs.stripe.com/error-low-level#post-requests), stop retries with either the old key or a replacement. Reconciliation may require support. A perfectly repeatable reply can coexist with an unsettled outcome.

Leach’s separate [Rocket Rides worked example](https://brandur.org/idempotency-keys) divides local work into recoverable phases and gives the external charge its own key. It is a design for an application calling Stripe. The public contracts leave Stripe’s replica coordination, commit boundaries and precise recovery algorithm unspecified. In particular, the v2 contract does not establish that Stripe uses those phases.

### Airbnb and Shopify recover work across owners

**Airbnb.** In [*Avoiding double payments in a distributed payments system* (2019)](https://medium.com/airbnb-engineering/avoiding-double-payments-in-a-distributed-payments-system-2981f6b070bb), Jon Chew and Ninad Khisti describe Orpheus. Clients save a key before calling. The service records the request, makes the remote call outside the local transaction and records the result in another transaction. On retry it can ask the peer for status. They report choosing authoritative reads because a lagging replica could miss a completed payment. The duplicate-payment sequence in their article is illustrative.

They also describe expiring leases and a separate limit on retries. Their advice to allow more time for a lease than for the remote call reduces overlap. **Deduction.** No such timing choice proves that a delayed call has stopped. The report does not establish how every external processor rejects stale attempts.

**Shopify.** [Todd Jefferson’s 2019 account](https://shopify.engineering/building-resilient-graphql-apis-using-idempotency) describes an internal Payment Service that can reject overlapping calls by client and key. A durable request record supplies completed replies or identifies named steps to recover before continuing. Deployments must still understand old recovery points. [Yash Kapadia’s 2022 report](https://shopify.engineering/technology-behind-navigating-recurring-payments-india) describes a provider requiring an order followed by a payment. Duplicate order receipts caused an error and allowed recovery. An order’s uniqueness alone cannot establish the number of payments against it.

Jefferson judged provider-specific repair too costly as the primary response to every timeout. [Bart de Water’s 2022 report, §§6–7](https://shopify.engineering/building-resilient-payment-systems) describes comparing charges, refunds and balances with partners and escalating unresolved discrepancies. The accounts address different stages. Request history guides the next attempt. Reconciliation checks whether independent owners ultimately agree.

### Which boundary does a key protect?

| Published behavior | Architectural deduction |
| --- | --- |
| [EC2 launch requests](https://docs.aws.amazon.com/ec2/latest/devguide/ec2-api-idempotency.html) have zonal scope when a zone is specified directly or through a subnet, otherwise regional scope. Parameter mismatches within scope can fail. | Changing placement can authorize another launch with the same token. A retry route must preserve the agreed scope. |
| [Adyen](https://docs.adyen.com/development-resources/api-idempotency) stores keys at company level for 7–14 days from submission. Simultaneous regional endpoints lack cross-region protection. Lowering a credential’s privileges may leave older replies accessible with known keys. | Duplicate suppression and current permission to view a reply are independent promises. Adyen’s documented fallback of omitting the key during an outage gives up the former. |
| [Google Cloud cluster creation](https://docs.cloud.google.com/managed-spark/docs/reference/rest/v1/projects.regions.clusters/create) returns the original long-running operation for a repeated request ID. The caller can [query its progress](https://docs.cloud.google.com/managed-spark/docs/reference/rest/v1/projects.regions.operations/get). | Recovering the same accepted operation can be enough. Acceptance alone says nothing about whether the cluster is ready. |
| [Amazon SQS FIFO](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessage.html) accepts repeated sends with the same deduplication ID during its five-minute window while suppressing another delivery for those sends. | That decision concerns admission to the queue. A consumer that loses its acknowledgment after a local change still needs to recognize the event. |

Malcolm Featonby [simulates retries of an EC2 launch](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/). The caller sees the same instance identifier with its status updated from pending to running and later to terminated. Geewax prioritizes recovering the original reply. Featonby wants automatic retries to identify the successful launch even as the resource changes. He describes retention for the instance lifetime plus an allowance for late arrivals, without specifying a fixed grace period. A caller can [look up the launch token](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_DescribeInstances.html), but [an immediate read can miss a successful launch](https://docs.aws.amazon.com/ec2/latest/devguide/eventual-consistency.html).

### One logical owner can have several coordinators

**Public contract.** [DynamoDB transactional writes](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html) recognize a client token for ten minutes after the first request completes. Changed parameters cause a mismatch. A matching retry can encounter an active transaction. Even after success, [capacity reporting](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html) can change from writes to reads.

**Published mechanism.** Joseph Idziorek and colleagues describe [coordinator recovery in *Distributed Transactions at Scale in Amazon DynamoDB*, USENIX ATC 2023, §3](https://www.usenix.org/system/files/atc23-idziorek.pdf#page=7). Coordinators keep durable transaction records. Recovery managers find stalled transactions and arrange for another coordinator to finish them. Two coordinators can overlap because storage nodes ignore duplicate writes for the transaction.

**What transfers.** Correctness can come from the participant enforcing one effect even while multiple workers try to finish it. This differs from excluding an old worker at takeover. The paper describes the client token and internal transaction identifiers but leaves their mapping unspecified. The ten-minute client promise gives no precise deletion schedule for internal recovery records.

## How long the guarantee lasts

Three clocks answer different questions.

* **Attempt deadline.** When does the caller stop waiting? A deadline says nothing about whether the request committed.
* **Ownership period.** When may someone investigate or resume abandoned work? An expired lease says nothing about whether the previous worker sent a request.
* **Recognition period.** Until when will the owner recognize K or P? Count delayed delivery, offline clients, operator resubmission and recovery. Each owner has its own starting point and window. A retry sent just before expiry can arrive after it.

After complete erasure an old key looks like a first use. Leach [recalls delayed deletion and customers reusing keys for overnight reconciliation](https://brandur.org/fragments/idempotency-keys-crunchy). Yesterday’s successful late replay gives no assurance about today’s. Keep unresolved obligations recoverable even after ordinary response replay ends.

There are stronger alternatives to treating a forgotten key as fresh. Liskov, Shrira and Wroclawski’s [*Efficient At-Most-Once Messages Based on Synchronized Clocks*, 1991, fig. 1](https://groups.csail.mit.edu/ana/Publications/PubPDFs/Efficient%20At-Most-Once%20Messages%20Based%20on%20Synchronized%20Clocks.pdf#page=5) retains a timestamp bound when discarding individual entries. An old message can be rejected as a possible duplicate. Their clock-skew assumption affects performance. Rejection may also catch legitimate delayed messages that then need recovery. RIFL [uses acknowledgments and client leases](https://web.stanford.edu/~ouster/cgi-bin/papers/rifl.pdf#page=4) to make stale retries detectable. Neither approach can recreate an erased receipt.

**Safety** here means at most one committed draft per scoped intent, no conflicting substitution and no unauthorized disclosure. Many attempts may run and zero may succeed. Replicas must preserve the decision through failover, upgrades and recovery. Restoring drafts without their replay history can reopen old decisions. Resolve those gaps before admitting affected retries.

**Progress** requires someone to resume pending work, eventual access to the necessary owners and a way to learn the result. Bound automatic retries and assign unresolved work to a recovery process. RIFL’s [§9 on client failures](https://web.stanford.edu/~ouster/cgi-bin/papers/rifl.pdf#page=14) limits its exactly-once guarantee when the client loses state. Without sufficient evidence, preserving safety can leave an operation pending indefinitely.

## Choosing the smallest sufficient guarantee

| Approach | Use it when | Remaining question |
| --- | --- | --- |
| Resource identity | A caller can name an object before creation, or one irreversible transition is allowed per object. [A revision precondition](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.1) can protect intervening edits. | [Did this submission make the change?](optimistic-locking.md#who-decides-after-a-conflict) Can deletion and name reuse admit a stale create? |
| Operation identity | Identical purchases may both be legitimate, the owner assigns the resource name, or the original receipt matters. | Can the caller preserve one key per decision? Two new keys can still cause two purchases. |
| Inquiry and reconciliation | An attributable record exists and the caller can wait. A confirmed match may avoid another write entirely. | Can the caller locate it without the missing reply? Does absence rule out a future commit? |

These approaches work together. [Stripe recommends using a key when creating a PaymentIntent and retrieving the same object on resumption](https://docs.stripe.com/payments/payment-intents). The [PaymentIntent contract](https://docs.stripe.com/api/payment_intents) limits that object to one successful charge across payment attempts. The key protects creation, the object tracks the purchase, and a query reveals progress. Two separately created objects have separate limits.

For a simple state assignment, ask what happens after an intervening change. [Shopify’s public Admin API guide](https://shopify.dev/docs/apps/build/apis/graphql-admin/implementing-idempotency#how-idempotency-protection-is-implemented-on-the-server-side) illustrates a client activating a location, another deactivating it and the first retry returning *inactive* within the 24-hour window. Repeating activation would undo the intervening change. This example concerns a separate API from the internal Payment Service.

If repeated addition to a unique favorites list is acceptable and current membership answers the question, a separate history of submissions adds little.

**A check for the planned shop.** Lose the reply, change the price, disable Catalog and send the same submission to B. The buyer should recover the original draft with one publication obligation. Restore Catalog and the original offer. Send identical terms with a new key. The buyer should now have two distinct drafts, each with its own obligation. Only placement may start checkout.

**Source access.** Manning provides a chapter preview and public notes on [reply consistency](https://livebook.manning.com/learn/concepts/response-deduping--technique/api-design-patterns) and [input fingerprints](https://livebook.manning.com/learn/concepts/request-fingerprint--data-structure/api-design-patterns). Full chapter access on the publisher’s site is restricted. Engineering accounts describe practices at publication time. The hypothetical sequences and verification example make no claim of a production incident or completed template tests.
