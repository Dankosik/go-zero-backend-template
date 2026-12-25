# Retry with backoff

Architectural study · 16 December 2026 · [Pattern catalog](../README.md)

**A retry helps when repeating is safe and another attempt reaches spare capacity in time; it prolongs outages when extra work keeps queues longer than caller timeouts post-fault.** Both happen when one recovered reply delays peers. Measure recovery by **timely goodput** (distinct ops/s delivering useful results pre-deadline); track accepted-write outcomes separately.

## Reservation flow and four decisions

Path: `Client fleet → Gateway → Orders (pending K) → Inventory (atomic stock + result K)`. Orders saves K’s outcome for local replay. Under partial failure, silence cannot distinguish unsent, queued, running, or committed work; independent layer timeouts spawn fresh branches unless repeats join pending work; pre-admission refusals prove nothing about earlier attempts, and recognized duplicates still spend receive/auth/lookup capacity.

Apply across **all attempts** for K (see [request idempotency](request-idempotency.md) for Birrell & Nelson RPC uncertainty, Saltzer/Reed/Clark E2E duplicate suppression, Featonby idempotent APIs, key binding, retention, external side effects):

| Evidence at Orders | Decision |
| --- | --- |
| Pre-send error or guaranteed pre-exec refusal; no prior attempt acted. | **Retry** if transient, permitted, in budget, healthy path exists (isolated busy worker ≠ overloaded partition). |
| Lost reply, post-dispatch timeout, or earlier attempt may still run. | **Reconcile** under K: fetch result, join pending, or replay in safe horizon (absence still races late original). |
| Safe attempt exceeds deadline, work stays valuable. | **Defer** only if durable owner accepts obligation & caller accepts pending; retain K, pace work, assign expiry owner. |
| Invalid intent, definitive decline, no capacity, budget spent. | **Stop** sync retries, propagate reason, return known decision or keep unresolved writes (stop never turns unknown into decline). |

**Ordering ≠ dedup:** Delayed *first* arrival setting quantity=2 post-cancellation isn't a duplicate—check expected rev or terminal state ([RFC 9110 §13.1.1](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.1); [optimistic locking](optimistic-locking.md)). **Progress:** Sync retries need wait+attempt+commit+reply time; bound status lookups & deferred queues so synchronized lookups never starve original holds.

## Amplification, overlap, and backoff

Models assume 1 downstream call/attempt (no fan-out); counts include initial send.

* **Multiplicative (`∏ A_i`):** 3 attempts each at client, gateway, Orders → `3×3×3 = 27` calls. [Brooker](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/): 5 layers = **`3⁵ = 243`** (3 attempts/layer; 3 *extra* retries/layer = **`4⁵ = 1,024`**).
* **Independent serial model:** Failure `p`, limit `A`, unlimited time → mean **`1 + p + … + pᴬ⁻¹`**, success **`1 − pᴬ`**. At `800 ops/s`, `10%` independent fail: 1 owner gets `99.9%` success for **`888 attempts/s`** (mild tests barely distinguish policies; correlated outages drive `P(fail|first fail) → 1`):

| Owners (3 attempts each) | Max | Mean @ 10% | Mean @ 90% |
| --- | ---: | ---: | ---: |
| Orders | 3 | 1.1100 | 2.71 |
| Gateway + Orders | 9 | 1.1111 | 6.13 |
| Client + Gateway + Orders | 27 | 1.1111 | 9.42 |

* **Slow overlap:** Timeouts `800/500/300 ms`, `50 ms` pause, 3 attempts/layer, `350 ms` work (no cancel/join) → starts at **`850i + 550j + 350k`** ms (`i,j,k ∈ {0,1,2}`): 2nd Orders `350 ms`, 2nd gateway `550 ms`, **4 overlap @ `1,400 ms`** (`1,100/1,200/1,250/1,400`), client quits `2,500 ms` (6 start & 9 finish after), last finishes **`3,850 ms`** (`1,350 ms` post-abandon).
* **Fast burst:** Retryable `5 ms` refusals + `10 ms` gaps fit all 27 serial attempts in `27×5 + 26×10 =` **`395 ms`** (inside `800 ms` propagated deadline; cancel reclaims only stoppable work, never commits).
* **Backoff & jitter:** [Metcalfe & Boggs (1976 §4.4)](https://www.cl.cam.ac.uk/teaching/0809/DigiCommI/metcalfe1976ethernet.pdf#page=6) double wait on collision (timeouts are weaker signals); [Floyd & Jacobson (1994 §VII)](https://www.cl.cam.ac.uk/teaching/2021/CompNet/files/p122-floyd.pdf#page=13) show independent timers sync and randomization breaks coupling. For 100 simultaneous calls (`200 ms` timeout, `1 s` deadline):

| Policy | 2nd send | 3rd send |
| --- | --- | --- |
| None | 200 ms | 400 ms |
| Fixed 100 ms | 300 ms | 600 ms |
| Exp (100, 200 ms) | 300 ms | 700 ms |
| Full jitter | 200–300 ms | 400–700 ms |

Full jitter averages `10` sends/`10 ms` on round 2, clusters mid-window on round 3 (sum of two uniforms), **halves mean wait**; spread *after* server min delay. All four spend 300 calls if all fail; wait cap alone retries forever.

### Can the queue drain?

FIFO fluid model (work continues past timeout): **`dQ/dt = F + R − C`**, wait **`≈ Q/C`**. At **`C = 1,000/s`**, **`F = 800/s`**, **`Q = 300`** (`300 ms` wait > `200 ms` timeout; only 2 extra calls/`10 ms` fit; sleeping retry timers hidden from `Q`): `R = 0 → −200/s` (**`1.5 s`** clear); `R = 100 → −100/s` (**`3 s`**); `R = 200 → 0` (**no drain**); `R = 800 → +600/s` (**grows**). With 1 retry allowed, **<1 in 4** requests can retry while draining (dividing capacity by 27 is worst-case only). **Rejection cost:** refusals at **`5%`** attempt cost × **`2,000/s = 100` attempt-equiv/s**, erasing the `F=800, R=100` drain margin (balance each scarce resource separately). Fresh load fitting while retries keep timing out post-recovery is a **metastable failure** ([Bronson et al. HotOS 2021 §2.1](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf#page=2): trigger vs. sustaining feedback).

## Who can authorize another attempt?

**Orders** decides hold retries (owns K + lookups), **Inventory** controls admission, client/gateway poll status without restarting holds; propagate budget/cancel down, overload/stop/outcome up.

| Scope | Controls | Residual failure |
| --- | --- | --- |
| Per-layer independent | Local pre-send retries. | Outer retries reset inner caps; timeout hides running work. |
| Single owner (Orders) | Caps holds at 3/K if repeats share state. | All orders spend caps together; no fleet bound. |
| Shared partition budget | Caps fleet retries (e.g., 100/s) + per-K cap. | Hot tenant drains pool; capacity drop erases margin; zero retries won't fix excess `F`. |

Three *retry budgets*: (1) **Per-op**—travels with K counting every extra leaf call (incl. restarted inner paths; needs one owner or disjoint shares); (2) **Per-client**—[Finagle](https://twitter.github.io/finagle/guide/Clients.html#client-retries) shares across auto+app retries; [Brooker (2022)](https://brooker.co.za/blog/2022/02/28/retries.html) showed splitting fixed load across many fresh clients weakens throttling (load-independent random failures); (3) **Aggregate fleet**—common admission point or disjoint shares + burst/concurrency caps (server hints lag fleet enforcement). **Denominator:** 10 retries / 100 *first* attempts = **`1.10×`**; ≤10% of *all* attempts = `1/0.9 ≈` **`1.11×`**; success-replenished credits still fund outage bursts.

**Immediate vs. backed-off & upstream admission:** In *SRE* (2016), [Forero Cuervo (ch. 21)](https://sre.google/sre-book/handling-overload/#handling-overload-errors-AVsjHJ) permits immediate retry 1 layer up from a rejecting worker in a large pool + client budgets, backend feedback, [client adaptive throttling](https://sre.google/sre-book/handling-overload/); [Ulrich (ch. 22)](https://sre.google/sre-book/addressing-cascading-failures/#retires) prescribes jittered exp backoff + per/cross-request caps for correlated overload; [Brooker](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/) favors one retry layer for cheap ops. [WeChat DAGOR (Zhou et al. SoCC 2018 §§4.1–4.3)](https://arxiv.org/pdf/1806.04075#page=9) tunes admission via queue delay and returns admission level upstream, throttling *first* attempts too. Retry immediately only on isolated definitive refusal with a healthy alternate worker (not same hot partition); move admission upstream when refusals consume the bottleneck.

## Experiments and simulations

| Study & source | Observed mechanism / metric | Boundary / limit |
| --- | --- | --- |
| **Brooker 2015** ([Backoff & Jitter](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/)) | Simultaneous writers contend on 1 object (1 wins/round, leaves); deterministic retries scale **`N(N+1)/2`**; at `N=100`, full jitter >halved calls. | Closed finite group making progress; no new arrivals. |
| **Brooker 2022 & Schroeder** ([Backoff?](https://brooker.co.za/blog/2022/08/11/backoff/); [NSDI 2006 Fig. 1](https://www.usenix.org/legacy/event/nsdi06/tech/full_papers/schroeder/schroeder.pdf#page=2)) | Sustained independent arrivals: backoff barely cut amplification; in bounded serial pools, waits delayed fresh jobs. | Closed-loop tests hide overload from open arrivals. |
| **Little’s Law** ([1961 Theorem 1](https://bpb-us-e1.wpmucdn.com/sites.mit.edu/dist/9/2055/files/2020/05/ContentServer.pdf#page=2)) | Postponement preserves steady-state retry rate; **`100` retries/s × `2 s`** wait = **`~200`** waiters. | Steady-state mean only; does not bound wave peaks. |
| **Isaacs et al.** ([HotOS 2025 §§2–5 Fig. 4](https://sigops.org/s/conferences/hotos/2025/papers/hotos25-106.pdf#page=4)) | `10` req/s server, `5→15→5` req/s (`5 s` timeouts): recovered at queue cap **`35`**, stuck at **`150`**. | Synthetic emulation had **`20%`** higher post-trigger retry fraction than sim at 150 (unexplained). |
| **Huang et al.** ([OSDI 2022 §5.2 Fig. 5](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=12)) | Replicated DB @ **`~6,200`** inserts/s (`3 s` timeout, 4 retries, 1 layer): **`80%`** primary CPU cut for **`10 s`** spiked attempts **`~20,000/s`**, goodput **`~600/s`**, blocked 500 s recovery; **`9 s`** cut or **`~4,200/s`** baseline recovered. | Varied fault duration/severity/load; jitter unresolved. |

## Production incidents

Selected for mechanism comparison ([Huang et al. §2 Table 1](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=4) marks retries for AWS4 omitted from its list; neither estimates population base rates):

| Incident & source | Observed mechanism / metric | Boundary / limit |
| --- | --- | --- |
| **Pokémon GO (2016)** ([SRE Workbook 2018 ch. 11 Fig. 11-6](https://sre.google/workbook/managing-load/#pokemon-go-on-gclb)) | LB retried slow reads, reconnects halved global LB capacity; fast errors synced app immediate+fixed retries → **`20×`** prior peak; pool isolation/expansion + admission caps recovered; later capped jittered exp backoff. | Fast errors & slow timeouts both sync callers; peak isolates neither per-player attempts nor backoff effect. |
| **Slack (22 Feb 2022)** ([Nolan](https://slack.engineering/slacks-incident-on-2-22-22/)) | Rollout cache loss turned membership misses into all-shard queries; DB timeouts blocked refill; clients with exp backoff + jitter still amplified load. Startup throttling, narrower query, replicas recovered (early relax relapsed). | Attempt cost jumped; warm-cache caps over-admit cold work; retry share unquantified. |
| **DynamoDB (20 Sep 2015)** ([AWS](https://aws.amazon.com/message/5467D2/)) | Network blip synced storage-server partition-map renewals near timeout; late renewals withdrew servers & retried, starving healthy renewals & admin scaling (**`55%`** customer error rate); pausing requests enabled scaling. | Healthy callers still renewed; isolate admin/repair paths from retry load. |
| **AWS Regional (7 Dec 2021)** ([AWS](https://aws.amazon.com/message/12721/)) | Scaling surged inter-network conns; delays drove retries while latent bug broke backoff; congestion blinded monitoring. Moving internal DNS, isolating traffic, scaling recovered. | Network path bottleneck (no deep app stack); preserve independent observability. |
| **GCS (9 Jun 2015)** ([GCS](https://status.cloud.google.com/incidents/NSJpAj3UY7X5vQB9mrQG)) | Dependency default enabled retries; low-volume canary missed thread-pool exhaustion at scale (**`52.7%`** avg global error rate); disabling retries resolved. | Low-volume canaries miss scale-triggered exhaustion. |
| **Cloudflare (12 Sep 2025)** ([Cloudflare](https://blog.cloudflare.com/deep-dive-into-cloudflares-sept-12-dashboard-and-api-outage/)) | Dashboard loop sent excess *new* calls + retries; tenant restart synced re-auth; extra capacity helped API while dashboard stayed impaired; throttling + revert fixed. | Hard to separate retries from fresh calls; loops minting new IDs bypass per-key accounting. |
| **GitHub Token (17 Aug 2026)** ([GitHub](https://www.githubstatus.com/incidents/zkxwbgr0cnmx)) | Proxy cap + saturated LBs slowed auth; client retry loop drove **`7–9k → 70–100k req/s`**. Most services recovered `16:36` UTC; partially disabling token retries (`19:13`), cutting gateway retries, blocking, regional ramp recovered `21:02`. | Overlapping mitigations prevent isolating one lever; no controlled schedule comparison. |
| **GitHub LFS (25–26 Nov 2026)** ([GitHub](https://www.githubstatus.com/incidents/m0wvf9pt3l0l)) | Regional overload: auto-retries rescued many transfers with longer waits; operators shifted load to spare regions. | Shows individual rescues without rescue rate or duration impact. |

## Detecting delayed recovery

1. **Count ops & attempts separately:** Cohort by original arrival time through deadline (track post-deadline separately): downstream attempts/op, 1st-attempt success, timely retry recovery, unresolved writes (dividing current attempts by current fresh arrivals misassigns old retries).
2. **Locate bottleneck:** Post-recovery, check per-partition queue age, refusal cost, work past caller expiry, pending retry timers, waves spaced by `timeout + wait`; flat fresh + rising attempts + falling goodput confirms amplification.
3. **Test hypothesis:** Controlled replay holding fresh load, mix, fault constant—compare suppressed, bounded, unchanged retries on queue age + timely goodput recovery (growing queue with fewer retries → missing capacity/excess `F`; falling goodput on empty queue → retries rescued work).
4. **Restore in stages:** Reserve reconciliation/repair capacity, cancel safe expired work, count deferred backlog in returning load, ramp while backlog shrinks and timely completions hold, revert last step if queue age/timeouts climb.

**Simplicity & measurement checklist:** One-attempt budget → single call + surface outcome/uncertainty. Rare independent losses + headroom → one owner + small cap + deadline; add shared budgets when collective retries block recovery, durable deferral only if delay is acceptable and pending work has an owner. Measure partial-failure headroom, late-work/refusal costs, alternate-target health odds, and authority idempotency retention (incidents give neither universal thresholds nor timeliness guarantees).
