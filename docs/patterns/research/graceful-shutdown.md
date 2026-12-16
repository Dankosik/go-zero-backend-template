# Graceful shutdown

Architectural study · 16 December 2026 · [Pattern catalog](../README.md) · [Operations](../../operations/README.md#lifecycle) · [Verification plan](../../../tests/README.md#minimum-failure-matrix)

**How can a retiring replica transfer responsibility for unfinished work safely?** Close admission, finish what fits in the remaining time and leave each outstanding promise with an owner that can recover it. The hardest part is making the *old* attempt safe even after the replacement has taken over.

Consider a stock service. Replica **A** is handling a reservation when the controller retires it. A caller could lose the reply to a successful write. A queue could give the same reservation to **B** while A's write is still travelling to the ledger. Waiting for A to go idle can take forever if it keeps admitting work. Killing it cannot recall messages it already sent.

The service, sequence diagram and worked examples below are hypothetical. The linked operational accounts, experiments and protocol rules identify what their authors established. The handoff rules and calculations are deductions for this model.

## Who accepts, finishes and reclaims work

| Owner | Decision or state it controls | What it cannot establish alone |
| --- | --- | --- |
| Deployment controller | Which replicas should serve, when retirement starts and when it will force exit | Whether every router has switched or a write committed |
| Routing control plane | Desired membership and readiness | Which route a particular caller still uses |
| Forwarding nodes and clients | Cached destinations, open connections and streams | Whether a request with a missing reply took effect |
| Queue | Durable jobs, temporary delivery claims and acknowledgement status | Whether an expired worker can still write |
| A and B | Local admission, active tasks, prefetched deliveries and use of dependencies | Exclusive authority over a shared resource |
| Stock ledger | Committed stock, operation outcomes and any enforced ownership generation | Whether the caller got the reply or the queue recorded completion |

### A coordinated retirement

Here **R** is a caller's request, **J** a separate leased job and **K** an earlier job already committed. The router lane combines membership propagation and forwarding. “Settled” means the queue durably accepted the acknowledgement. This example assumes the queue can confirm settlement and redelivers unfinished work after release or lease expiry.

```mermaid
sequenceDiagram
    participant C as Controller
    participant R as Router
    participant A as Replica A
    participant S as Stock ledger
    participant Q as Queue
    participant B as Replica B
    R->>A: Forward request R
    Q->>A: Lease job J
    A->>S: Reserve stock for R
    A->>Q: Acknowledge K
    B-->>C: Ready for work
    C->>R: Begin withdrawing A
    C->>A: Retire by deadline
    A->>A: Close both admission paths
    A->>Q: Stop new assignments
    par While withdrawal propagates
        R->>A: Late request
        A-->>R: Decline before admission
        R->>B: Route new work
        Q->>A: Delivery already in flight
        A-->>Q: Release unstarted delivery
        Q->>B: Reassign it
    and While A drains
        S-->>A: R committed
        A-->>R: Return result of R
        Q-->>A: K settled
        A->>S: Reserve stock for J
        S-->>A: J committed
        A->>Q: Acknowledge J
        Q-->>A: J settled
    end
    A->>A: Wait for tasks, then release resources
    A-->>C: Drained
```

1. **Serve.** A admits R and J and tracks them until their last dependent action finishes. A delivery can be buffered before a worker starts it. An open connection can carry more than one operation.
2. **Withdraw.** The controller checks that B can serve. It initiates routing withdrawal and signals A on independent paths. A stops requesting jobs and stops local schedulers that originate work. It returns unstarted deliveries where possible. If a release is lost, the queue still owns the job.
3. **Close admission.** Each new operation either enters A's tracked set before closure or is refused. A separate check followed by unprotected registration lets shutdown see an empty set in between. Enforce the boundary on new requests over existing connections too. The diagram chooses immediate closure. A bounded period of accepting stragglers is another option.
4. **Drain.** A can still receive replies, renew active claims, finish transactions, return results and settle jobs. An admitted request may start a necessary child task during drain. Its parent must remain accountable until that task finishes or durably transfers responsibility. The number of active tasks can temporarily grow even with admission closed.
5. **Release dependencies.** Keep each resource until its last user stops. A checkpoint writer still needs storage, a renewal loop still needs the queue, and an accepted connection still needs its reply path after the listener closes. Stop producers of telemetry before a bounded final flush. Cancellation requests alone prove none of these users have stopped.

If time runs out, the controller can force exit. The recovery path must tolerate a missing final notification, an uncertain commit and lost telemetry. The controller can establish process death without knowing the outcome of any of them.

## How much time is enough?

The caller's timeout, the queue's lease, routing propagation and the controller's deadline run independently. Extending the grace period can *increase* the time A and B overlap.

**Worked example.** Suppose A gets notice one second after the controller starts the grace period and stops taking jobs immediately. It admits late requests for another three seconds. From the last admission, all requests together need at most six seconds to finish, including replies. Existing jobs can finish or reach durable checkpoints in eight seconds from notice. Final cleanup needs two seconds.

| Path | Latest finish since the controller's decision |
| --- | --- |
| Requests | 1 + 3 + 6 = 10 seconds |
| Jobs | 1 + 8 = 9 seconds |
| Exit after both paths | 10 + 2 = 12 seconds |

The longer path governs only if the two bounds hold **under concurrent load**, including contention, callbacks and cancellation. Serial work on a saturated ledger must be counted. Closing request admission immediately would move the exit bound to 11 seconds, at the cost of refusing late arrivals. With unbounded route propagation, a local cutoff still bounds intake. With unbounded execution, no finite wait guarantees completion. Even a timely response handoff to the transport cannot prove receipt by the caller.

### Which late requests can move?

Readiness withdrawal asks others to change their behavior. A's gate decides what actually enters. An outer router can still select a node after its inner proxy has lost its last destination. The [Kubernetes networking proposal on terminating endpoints, motivation and local routing examples](https://github.com/kubernetes/enhancements/blob/master/keps/sig-network/1669-proxy-terminating-endpoints/README.md#motivation) describes keeping a still-serving local path for that interval. Closing the inner path first can lose the request before A can even refuse it.

For multiplexed connections, [HTTP/2, RFC 9113 §6.8](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.8) gives the peer more information. A server can announce shutdown, allow at least one round trip for racing streams and then narrow the highest stream it might have processed. Streams above that boundary can move to another connection. An unanswered request at or below it may already have changed state. This is a protocol rule, with no bound on when every router converges.

## When both replicas can still write

**Failure trace.** Consider J in isolation, reserving one of ten units. A has twelve seconds to retire. Five seconds remain on J's lease. Queue and ledger share no transaction.

| Elapsed | Event | What survives |
| --- | --- | --- |
| 0 s | A closes admission with J running. | The queue records A's claim. There is no result for J. |
| 3 s | A sends a write. The network delays it. | A lookup still finds no reservation. |
| 5 s | The lease expires and B acquires J. | B may try J. A's message is still in flight. |
| 6 s | B reserves one unit and acknowledges J. | Nine remain. The queue may already have forgotten J. |
| 8 s | A's earlier write reaches the ledger. | An unconditional decrement leaves eight. A ledger that recognizes J returns its saved result and leaves nine. |

Killing A at second four permits the same history. Now reverse the order. Let A commit first, then die before acknowledging J. B can be the only running worker and still repeat the effect. These histories separate two obligations.

**Idempotency for one reservation.** J must identify the same business operation even when B gets a new delivery identifier. Bind J to the caller and intended change. The ledger must serialize competing attempts and commit the outcome alongside the stock change. Two independent absence checks can both pass. Return the saved outcome on replay and reject conflicting input. Keep that evidence reachable through upgrades, repartitioning and allowed replay, or reject attempts too old to recognize. [Pat Helland, *Life beyond Distributed Transactions*, CIDR 2007, §5](https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf#page=7) explains why duplicate history must follow the entity. [Collin Lee et al., *Implementing Linearizability at Large Scale and Low Latency*, SOSP 2015, §§2–3](https://web.stanford.edu/~ouster/cgi-bin/papers/rifl.pdf#page=3) show how retries find a durable completion record.

**Reject stale authority.** Suppose A and B can also issue *different* commands as successive owners of a stock partition. A late stock count with a fresh identity could overwrite B's correction. Give each successive owner a higher generation. The ledger checks the generation atomically with the write. [Install B's generation there before B relies on exclusive control](distributed-lock.md#can-two-correctly-fenced-writes-lose-a-change). A ledger that only remembers the highest generation seen can still accept A between reassignment and the first write from B. A version precondition can protect a particular revision. Neither technique alone prevents B from repeating a reservation A already committed.

**Why elapsed time is insufficient.** [Cary Gray and David Cheriton, *Leases*, SOSP 1989, §5](https://web.eecs.umich.edu/~mosharaf/Readings/Leases.pdf#page=6) reason about cache rights under bounded clock drift. [Martin Kleppmann's 2016 argument for fencing](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html) permits a pause after the last local check or a delayed packet. [Mike Burrows, *The Chubby Lock Service*, OSDI 2006, §2.4](https://storage.googleapis.com/gweb-research2023-media/pubtools/4444.pdf#page=5) describes validation by the recipient and the weaker protection of delaying reacquisition. In our model the queue's timer restores progress. Its expiry conveys no revocation to the ledger.

## What survives a crash

[Jerome Saltzer, David Reed and David Clark, *End-to-End Arguments in System Design*, 1984, “Delivery guarantees” and “Duplicate message suppression”](https://web.mit.edu/saltzer/www/publications/endtoend/endtoend.pdf#page=5) distinguish message delivery from completing the requested action. In this example a successful reply promises a committed reservation. Acknowledging a job permits the queue to forget it. Either signal can be lost.

| Interruption | What advance notice buys | Who recovers after abrupt loss |
| --- | --- | --- |
| Before execution or after confirmed rollback | A can release a buffered job promptly or explicitly decline a request. | The queue can reassign J after expiry. For R the caller must retry unless the service already recorded an obligation to finish. |
| Write sent, result unknown | A can check the original identity while the ledger is available. | B must submit any retry to the same atomic decision. An empty lookup cannot exclude a delayed write. |
| Commit succeeded, reply or acknowledgement lost | A has time to send the result or settle the job. | The caller recovers R's saved result. On redelivery B recognizes J and acknowledges it without reserving more stock. |
| Long operation interrupted | A can save progress and yield at a step boundary. | The next worker resumes from a durable checkpoint. If the checkpoint moves ahead of the effect it skips work. If it lags, it may repeat work. |

**Safety.** Keep the obligation durable until completion or an agreed transfer. A queue can relinquish it once another durable owner has accepted responsibility and can discover the continuation. Tie renewals and releases to the delivery attempt so a late message from A cannot alter B's claim. Commit a checkpoint with its effects or make replay of each step safe.

An external effect has its own authority. If a carrier may have booked a shipment, the local ledger cannot settle that question. Use an operation identity the carrier honors across retries or retain the unresolved obligation for reconciliation. Without either duplicate suppression or a definitive outcome, retrying risks a second shipment and giving up risks leaving the order unshipped. [Amazon's account of idempotent requests](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/) discusses caller intent, late arrivals and the lifetime of that protection.

**Progress.** Abandoned claims must eventually expire or be released. Renew only while A can still make useful progress. A compatible successor must get time to run, read the old job and reach the next checkpoint. Dependencies must recover. If retries end, a durable unresolved record needs an owner responsible for deciding its fate.

## When is it worth waiting?

* **A stable point for change.** In [*The Evolving Philosophers Problem*, 1990, §§II–III, propositions 1–3](https://spiral.imperial.ac.uk/server/api/core/bitstreams/bfc13db8-4d0e-46aa-9ffc-d42e66a8506f/content#page=3), Jeff Kramer and Jeff Magee distinguish a passive node, which can still serve incoming transactions, from a quiescent one, which has no outstanding interactions and cannot acquire new ones. Their bounded-time result for independent transactions requires bounded exchanges and cooperating initiators. Our gate guarantees only that late arrivals cannot begin work. A request waiting for a downstream commit also falls outside the independent case.
* **One recovery path.** In [*Crash-Only Software*, HotOS 2003, §§1–5](https://www.usenix.org/legacy/events/hotos03/tech/full_papers/candea/candea_html/), George Candea and Armando Fox argue that eliminating a separate clean stop exercises recovery on every restart. They assume fast recovery, separate durable state and predominantly short, idempotent work. Even their proposal allows holding back traffic during recovery.
* **Reduce disruption.** [Cindy Sridharan, *Testing in Production, the hard parts*, 2019](https://copyconstruct.medium.com/testing-in-production-the-hard-parts-3f06cefaf592) treats entry into drain mode as a control-plane decision independent of individual requests. She advocates staging changes and watching callers and dependencies. [Alejandro Forero Cuervo, *Site Reliability Engineering*, first edition, O’Reilly, 2016, ch. 20](https://sre.google/sre-book/load-balancing-datacenter/#robust_approach_lame_duck) describes keeping the backend available for racing requests to avoid interrupting callers.

**Judgment.** Candea and Fox would eliminate a stop path that Forero Cuervo deliberately maintains. Their costs differ. For cheap reads or deterministic jobs with durable inputs, safe publication and spare capacity, bounded retry or redelivery can suffice. A drain earns its cost when interruption wastes substantial work, breaks sessions or triggers a surge of retries. Use resumable steps or paced reconnection when work regularly outlasts the window. Keep the same recovery rule for everything left unfinished.

## What operators and experiments show

### Routing and connection lifetime

**Google, operating practice.** In the [“lame duck” sequence in chapter 20](https://sre.google/sre-book/load-balancing-datacenter/#robust_approach_lame_duck), the scheduler initiates retirement. Connected clients receive a notice and idle clients learn through probes. The author reports typical propagation in one or two round trips. His 10–150 seconds for shutdown is service-dependent guidance. Clients perform the router's job and the backend still honors racing requests. In [chapter 19 of the same edition](https://sre.google/sre-book/load-balancing-frontend/), Piotr Lewandowski explains why independently cached routes can take longer. Separately, [Verma et al., *Borg*, EuroSys 2015, §2.3](https://storage.googleapis.com/gweb-research2023-media/pubtools/pdf/43438.pdf#page=3) report notice delivery about 80% of the time for preemption. This measures a different event from planned rollout or client convergence.

**GitHub and Slack, opposite sides of a listener handoff.** [Joe Williams and Theo Julienne, 2016](https://github.blog/news-insights/the-library/glb-part-2-haproxy-zero-downtime-zero-delay-reloads-with-multibinder/#haproxy-almost-safe-reloads) report customer impact on every reload. Despite an accepting successor, the old listener could accumulate connections in the few microseconds between its last acceptance and closure, then discard them. Sharing the queue preserved pending arrivals. [Ariane van der Steldt and Radha Kumari, 2021](https://slack.engineering/migrating-millions-of-concurrent-websockets-to-envoy/) report keeping old processes for hours to drain established sessions. Successive reloads left processes with different routing snapshots. A shared listener solves only the first problem.

**AWS, controlled scale-down.** [Yahav Biran, Sheetal Joshi and Yuval Dovrat, 2023](https://aws.amazon.com/blogs/containers/how-to-rapidly-scale-your-application-with-alb-on-eks-without-losing-traffic/) report a simulation peaking at 623 replicas. After changing health signaling and adding a 120-second wait, the reported average count of gateway timeouts fell from 340 to zero. The remaining 30 bad-gateway errors were observed by node probes. Multiple changes moved together. The wait establishes neither a measured propagation bound nor a portable grace period.

### Workers and reassignment

**Facebook, published queue design.** In [*FOQS*, 2021, “Dequeue” and “Ack/Nack”](https://engineering.fb.com/2021/02/22/production-engineering/foqs-scaling-a-distributed-priority-queue/), acknowledgements reach a buffer before a worker deletes the durable item. Losing that update can lead to redelivery after expiry under at-least-once delivery. Under the at-most-once policy the item expires instead. The reference model relies on the former. Sending K's acknowledgement alone cannot establish settlement.

**Shopify, reported deployment pressure.** [Kerstin Puschke, 2021, “Long Running Jobs”](https://shopify.engineering/high-availability-background-jobs) describes about 40 core deployments a day. Restarting a long job from the beginning could prevent it ever finishing. Checkpointing after each iteration and requeuing transfers progress. The account leaves atomicity between a checkpoint and an external effect open.

**Confluent, controlled comparison.** [Konstantine Karantasis, 2019, figures 2–6](https://www.confluent.io/blog/incremental-cooperative-rebalancing-in-kafka/) describes a group that can leave a departing worker's tasks unassigned briefly while unaffected workers continue. In a separate three-worker benchmark, starting and stopping 90 connectors with 900 tasks took about 14 and 12 minutes respectively to stabilize under eager reassignment. Cooperative balancing took under a minute. These are aggregate experiment times. A single worker's retirement latency also depends on how long the group waits for it to return.

**Google, controlled worker loss.** In [Jeffrey Dean and Sanjay Ghemawat's *MapReduce*, OSDI 2004, §§3.3, 5.1 and 5.5](https://www.usenix.org/legacy/event/osdi04/tech/full_papers/dean/dean_html/#SECTION00055000000000000000), researchers killed 200 of 1,746 workers during a sort. Replacements started immediately on healthy machines. Some completed work had to be repeated because its output was local. The sort took 933 seconds, about 5% longer than normal. The cluster was mostly idle and the computation could publish outputs atomically. The result says little about a saturated service replaying external effects.

## How a correct drain can exhaust a fleet

**Hypothetical rollout.** Ten warm replicas can each finish 100 equal-cost jobs per second. New work arrives at 850 per second. Consider two ways to replace a pair.

| Order | What runs out | Consequence |
| --- | --- | --- |
| Withdraw first | Nine warm replicas have 50 jobs per second to spare. Eight fall short by 50. | One minute at eight adds 3,000 jobs. Even with all ten warm again, 150 spare completions per second need at least 20 seconds to clear the backlog. |
| Start replacements first | Suppose each live replica holds 20 ledger connections and the fleet can use 220. Ten old plus two warming need 240. | Even with ten still serving, the second newcomer cannot obtain its full share. Declaring it ready too early can reduce useful capacity. |

These are separate constraints. Count warm capacity available to accept work, then count **all** processes competing for scarce resources, including old generations still draining. The arithmetic assumes uniform work, even distribution and no retries. [Forero Cuervo, *Site Reliability Engineering*, first edition, 2016, ch. 21](https://sre.google/sre-book/handling-overload/) explains why request cost matters. [Mike Ulrich, ch. 22](https://sre.google/sre-book/addressing-cascading-failures/#process-updates) describes concurrent updates and retry amplification.

**Slack, production incident on 22 February 2022.** [Laura Nolan's account](https://slack.engineering/slacks-incident-on-2-22-22/) describes two uneventful 25% rollout steps followed by a third at peak traffic. Discovery agents restarted sequentially. Deregistration caused empty cache nodes to replace warm ones. Returning nodes were flushed for consistency. Some cache misses forced reads across every shard. Database pressure impeded cache refill and retries added load. Pausing the rollout was insufficient. Throttling client startup and changing the expensive query let caches refill.

The retiring process here was a discovery agent. Its departure changed the capacity of a different service. [Nathan Bronson et al., *Metastable Failures in Distributed Systems*, HotOS 2021](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf) distinguish the trigger from the feedback that sustains a failure. The operational question after stopping a rollout is which work can be reduced so recovery itself can run.

**AWS, recovery after adding capacity.** In the [25 November 2020 Kinesis incident](https://aws.amazon.com/message/11201/), fleet growth exceeded a per-server thread limit. Building routing state during restart competed with serving requests. AWS brought back only a few hundred servers per hour. The first group served at 10:07 a.m. PST and normal operation returned at 10:23 p.m. This was a fleet restart. It illustrates how a replacement can consume resources well before contributing capacity.

**Facebook, production test and separate incident.** [Kaushik Veeraraghavan et al., *Maelstrom*, OSDI 2018, §5.2.1, figures 8–9](https://www.usenix.org/system/files/osdi18-veeraraghavan.pdf#page=12) redirected new messaging sessions at minute 42 of a datacenter drain trace. Session count took about 25 minutes to halve. At minute 75 they began forcing remaining sessions to reconnect, pacing restarts because establishment was expensive. Separately, after a network partition, restoring replication at over ten times its normal rate saturated shared links. Budget for reconnects and catch-up as well as steady traffic.

### Deciding whether to retire another replica

[Clare Liguori's account of Amazon rolling deployments](https://aws.amazon.com/builders-library/automating-safe-hands-off-deployments/) describes an initial batch of up to 33% while retaining at least 66% serving. The stated premise is capacity to withstand losing an availability zone. In the example above even a 20% reduction creates a backlog.

Check useful completions, caller errors, age of the oldest waiting job and pressure on shared dependencies in the affected location. Compare versions and watch the whole fleet. Both versions can slow down equally when the ledger saturates. [*The Site Reliability Workbook*, first edition, O’Reilly, 2018, ch. 11, “Managing Load”](https://sre.google/workbook/managing-load/#handling-unhealthy-machines) explains how warming machines can hide a shortage. [Chapter 16, “Canarying Releases”](https://sre.google/workbook/canarying-releases/#selecting-and-evaluating-metrics) discusses representative outcomes and attribution. Pause on deterioration, reduce avoidable load and verify that backlog age falls before continuing.

## How to challenge the handoff

These are proposed observations for the reference model. The [verification plan](../../../tests/README.md#minimum-failure-matrix) distinguishes local checks from future durable services.

| Intervention | Decisive observation |
| --- | --- |
| Race registration with closure, including a request on an old connection and a prefetched delivery. | Every operation either joins the drain or remains unstarted and recoverable by its sender. No task touches a released dependency. |
| Delay A's write until B finishes. Then reverse the order and lose the acknowledgement. | Both runs leave nine units, one recoverable reservation and a settled job. A genuinely different reservation still succeeds. |
| Delay a different command from A until B has installed a newer generation. | The ledger rejects A even though its command identity is new. B can still update the partition. |
| Retire without notice, then repeat with a slow successor and a blocked telemetry destination. | Recovery finds the last committed step. Diagnostics have a bounded wait. The controller counts only the capacity actually serving. |

**Evidence limits.** None of the cited accounts measures this entire request, queue and ledger sequence together. A local decision still needs the tail of late arrivals, time to the last dependency use, the recovery delay after an unacknowledged commit and available capacity under replay. A clean process exit alone answers none of those questions.
