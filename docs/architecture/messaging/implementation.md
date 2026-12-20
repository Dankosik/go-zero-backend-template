# Stage 4 implementation and decision plan

[Stage 4 guide](README.md) · [Baseline](baseline.md) · [Verification and release](verification.md) · [Failure matrix](failures.md)

The [second review](review.md) records the decisions behind this 14-step proposal. PR numbers below label slices of work. No entry claims implementation or formal ADR approval. Each change includes its own diagnostic and failure evidence. Keep public capability flags unavailable until the complete selected path works.

## Decision owners

| Decision | Change to take to the owner |
| --- | --- |
| [ADR 002](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/002-delivery.md) | Preserve as historical and superseded |
| [ADR 004](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/004-contracts.md) | Specify Orders problem codes and replay equality, binary CloudEvents casing, escaping and raw time, saved destinations and retained job and wire versions |
| [ADR 005](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/005-delivery-profile.md) | Preserve the stack. Specify exhaustion, bounded postponement, reply isolation, independent history coverage, gap evidence, atomic redrive and shutdown |
| [ADR 006](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/006-observability.md) | Cover scan freshness, open gap age, stale capacity readings and redrive evidence alongside safe logging and telemetry boundaries |
| [ADR 007](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/007-release.md) | Require old job and event readers across independent releases, routing changes and new stream generations after restore |
| [ADR 009](https://github.com/Dankosik/go-zero-backend-template/blob/acce010/docs/decisions/009-repository.md) | Record add-worker, role-specific inventory, owner-level provisioning, ticker and durable smoke, and exact CI evidence |
| [ADR 011](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/011-postgres.md) | Record expected logins, initial and resumed migration admission, same-session DDL, effective grants and dedicated connection accounting |

Keep recovery under ADR 005 and link the [operator procedure](recovery.md). Record the worker shutdown contract alongside the existing lifecycle decision. Revisit a separate recovery ADR only if custody or approval ownership diverges. No new ADR number is assigned by this proposal.

## Dependencies

```mermaid
flowchart TD
    P1[1. Contracts and verification] --> P2[2. Worker role]
    P2 --> P3[3. River migrations]
    P3 --> P4[4. Local jobs]
    P1 --> P5[5. Event contracts]
    P1 --> P6[6. JetStream profile]
    P4 --> P7[7. Enqueue]
    P5 --> P7
    P7 --> P8[8. Relay]
    P6 --> P8
    P2 --> P9[9. Inbox]
    P5 --> P9
    P6 --> P9
    P8 --> P10[10. Recovery]
    P9 --> P10
    P10 --> P11[11. End-to-end failures]
    P4 --> P12[12. Product export]
    P8 --> P12
    P9 --> P12
    P10 --> P12
    P12 --> P13[13. Edited product]
    P11 --> P14[14. Release qualification]
    P13 --> P14
```

Use disposable adoption products before public export is ready. Keep the plain service path usable in every slice. If the combined Inbox and Outbox, recovery tools or release evidence are incomplete, withhold the corresponding release claim.

### PR 1. Contracts and verification

No dependency. Review the proposed changes with the owners above. Align [Orders HTTP outcomes](draft.md#http-outcomes-for-orders), time and destination identity, quarantine case and attempt identity, retention, shutdown and admission with the [failure matrix](failures.md). Separate experiments, CI and deployment evidence.

**Accept** when every promised result has an observable boundary, failure case, positive control and evidence owner. Link the rejected alternatives and unresolved measurements. **Return** by revising the proposal without runtime impact.

### PR 2. Worker database role

Depends on 1. Extend provisioning, the typed worker constructor, separate credentials and disposable target checks while preserving existing app and migration constraints.

**Accept** both Orders logins and [worker-only Audit](postgres.md#validate-the-selected-roles) with its migrator. Make the history check honor the declaration. Reject missing required roles, wrong target, inherited rights, DDL, journal and unrelated access. Preserve the four Data compositions. **Return** by withholding the worker selection and keeping the existing app path.

### PR 3. River migrations and grants

Depends on 2. Pin OSS and the matching driver. Qualify the [shared-session experiment](postgres.md), release history, package checks, grants and required source and license information.

**Accept** [fresh bootstrap and populated upgrade](postgres.md#admit-and-resume-one-release), crash between versions and after River commit, repeat, competing migrators and lock loss. Prove the same session executes protected DDL. Reject a broken prefix and unapproved target. Exercise InsertTx with positive and negative column grants and verify the actual final routines. **Return** by withholding new processes and preserving additive objects. Repair with a later migration.

### PR 4. Durable local jobs

Depends on 3. Introduce the [River client and lifecycle](jobs.md), retention, bounded rescue, scheduled fixture and local transactional completion without NATS.

**Accept** [DraftExpiryCheck](jobs.md#draft-expiry) through restart with NATS absent. Race an old claim against extension and cancellation. Check no early mutation, one current transition and atomic completion. Verify a stalled leader replacement, final-claim death and cleanup. Bound postponement if selected and exercise a stop during execution. **Return** by stopping new admissions and draining with a compatible worker.

### PR 5. Event contracts and generation

Depends on 1. Add Buf event generation, committed bindings, the [binary profile](contracts.md), retained wire cases and header ambiguity checks.

**Accept** two clean renders with intact RPC bindings. Prove discovery of event-only changes, retained nanosecond and new microsecond timestamps, duplicate and case-variant headers, and rejection of incompatible changes against [historical fixtures](verification.md#persisted-compatibility-fixtures). **Return** to old generation before first publication. Keep old readers once data exists.

### PR 6. JetStream resources and client

Depends on 1. Pin server and CLI, provision the local profile, scoped credentials, streams and subscriptions. Introduce the [native client path](delivery.md).

**Accept** stored publish, named pull, DoubleAck, authorized lookup, reconnect and independent progress. Test [role-specific reply prefixes](delivery.md#isolate-replies-by-role), wrong stream, negative ACLs, limits and inconsistent effective BackOff or pull settings. **Return** by stopping send and receive while preserving history pending owner disposition.

### PR 7. Transactional producer

Depends on 4 and 5. Add the immutable envelope, enqueue and [draft fixture](draft.md) with scoped replay, winning transaction and event binding.

**Accept** one publication per winner, replay after edits without Catalog, 422 mismatch and separate 409 cases on mounted Orders. Verify serialization and enqueue rollback, 500 outcome_unknown on lost commit evidence, preserved destination and zero NATS dependency in the API. Pin both expiry and publication job fixtures. **Return** by stopping the new writer and retaining compatible decoders and existing jobs.

### PR 8. Separate relay

Depends on 6 and 7. Add a dedicated command and isolated relay package, validation of PubAck, controlled attempts and safe confirmation metadata.

**Accept** outage recovery, lost PubAck, SIGKILL after PubAck and repeats beyond the duplicate window. Preserve bytes, identity and original destination across changed defaults. Observe actual NATS closure on drain and recovery after forced exit. **Return** to a compatible relay or pause within storage limits.

### PR 9. Transactional subscriber

Depends on 2, 5 and 6. Add the Inbox migration, separate Audit consumer, content comparison, post-commit acknowledgement and duplicate races.

**Accept** one effect through concurrent duplicates and crashes before and after commit, even across physical sequences. Check raw time, duplicate headers, independent logical subscriptions and buffered callbacks during shutdown. Plain Audit needs no River. **Return** by stopping pull while retaining durable state and the ledger.

### PR 10. Exhaustion and recovery

Depends on 8 and 9. Add [durable quarantine](recovery.md), advisory storage, retained history comparison, restricted inspection and redrive, operator decisions and revision gaps.

**Accept** [independent reconciliation](recovery.md#reconcile-independently) with the handler down, delayed earlier NAK, lost final advisory, mid-scan expiry, generation reuse and a late commit. Prove an interrupted redrive consumes one recorded attempt and closes atomically with the effect. Keep unknown outcomes open for reconciliation. **Return** by suspending automated recovery, preserving copies for manual reconciliation.

### PR 11. End-to-end qualification

Depends on 10. Use independent processes and images, controlled failures, lost confirmations, overload, forced exit, drain, minimum signals and redaction.

**Accept** the [full rehearsal](verification.md#decisive-end-to-end-rehearsal) and [additional fault cases](verification.md#recovery-and-shutdown-acceptance) on real processes. Check stale capacity probes, useful replay, safe reopening, last buffered delivery, callback joins, gap alerts and independent evidence before and after each fault. **Return** by blocking distribution of the faulty profile and keeping the regression checks.

### PR 12. Clean export and command independence

Depends on 4, 8, 9 and 10. Add capability selection, add-worker, per-command profiles, dependency closure, provenance, image contexts and probes. Include independent recovery tooling with subscriptions.

**Accept** the [product matrix](verification.md#product-matrix) and static dependency denials. Verify ticker and durable worker modes, one database setup per owner with separate secrets, jobs without NATS, Inbox without River, no relay or migration runner in the API and Solo during store outages. **Return** by removing unfinished choices from export while preserving existing profiles.

### PR 13. Component adoption after edits

Depends on 12. Implement [preview and patch](product.md#add-a-component-to-an-edited-product), trusted source selection, baseline comparison, safe application and explicit conflict handling.

**Accept** component and worker adoption with preserved handlers, configuration, SQL, recipes, tests and dependencies. A repeated installation produces no change. Conflict or stale inputs leave the original tree untouched. Rehearse interrupted application and restoration from the return patch. **Return** using the reviewed patch and old generator inputs while retaining applied migration history.

### PR 14. Compatibility, recovery and release

Depends on 11 and 13. Exercise adjacent releases, old jobs and event bytes, packaging and offline verification, MPL source access, replication, staggered restores and operator procedures.

**Accept** explicit evidence status for each of the [six release conditions](verification.md#six-adr-005-release-gates). Include retained jobs and routes under N−1/N, generation-aware restore, strict sync comparison, source retrieval and owner-measured recovery. Record open owner qualifications and block the associated claims. **Return** by blocking incomplete or incompatible promotion and keeping the previous verified image, config, schema compatibility, source, notices and recovery data.

## Open decisions and triggers

| Question | Initial direction | Revisit when |
| --- | --- | --- |
| Strict per-entity order? | Independent delivery with explicit gaps | A real subscriber cannot reconstruct a safe order |
| Event history length? | Measured finite horizon and recovery margins | Product load and SLO are known |
| HTTP replay window? | No automatic expiry in the disposable fixture | Before promising production retention and deletion |
| Permanent archive? | Retained completed River jobs | Recovery or audit exceeds safe retention |
| Worker isolation? | Separate queues and bounded concurrency | Contention or different availability targets are measured |
| Is the app's UPDATE(kind) authority acceptable? | Prove effective grants | Trust policy forbids modifying existing obligations |
| Retained scan cost? | Full repeated pass on modest history | Measured scan threatens capture deadlines |
| Production RPO and RTO? | Owner-supplied parameters | Before selecting replication, sync and backup policy |
| Access model? | Distinct runtime, provisioning and repair permissions | Before deployment to a concrete identity plane |
| Temporal? | Defer | Long coordinated workflows require a durable workflow owner |

Defer full shop and compensation logic, a generic saga orchestrator, Kafka and CDC, schema registry, event sourcing, general starter upgrades, production job dashboards, mandatory monitoring servers, multi-region coordination and automatic queue scaling. Reopen for actual requirements. See the [alternative comparison](README.md#alternatives-and-reversal-conditions). Carry [the Inventory and compensation scenarios](review.md#stage-5-handoff) to the shop owner.

## Where implementation starts

After the contract review, implement declared worker roles and qualify the migration boundary. The first complete executable slice saves a draft and scheduled expiry in one database transaction, stops every process, starts after the deadline and proves a single local transition with confirmed completion. Include rollback, lost COMMIT, an extension overtaking an old worker, permission denial, final-claim death and leader turnover. Only then add the publication job, relay and independent subscriber to the complete example. Wire contract and broker experiments may proceed independently after PR 1.
