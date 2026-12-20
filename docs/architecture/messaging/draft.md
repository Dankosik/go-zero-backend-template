# The first reliable draft

[Stage 4 guide](README.md) · [Event contract](contracts.md) · [Delivery](delivery.md) · [Rehearsal](verification.md)

The [shop's first milestone](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/services/README.md#two-independent-milestones) uses independent processes, an Orders database and an Audit database. A saved draft records an offer snapshot. Only a separate placement decision can start fulfillment. A successful response promises the draft, replayable outcome and one publication obligation. A caller needing proof of audit completion needs a separate result from Audit.

## End-to-end sequence

```mermaid
sequenceDiagram
    autonumber
    actor U as Buyer
    box Orders API process
        participant A as API replica
    end
    participant C as Catalog zrpc
    box Orders PostgreSQL
        participant P as Draft, receipt and River
    end
    box Orders worker process
        participant R as River relay
    end
    participant J as JetStream ORDERS
    box Audit process
        participant W as Durable pull worker
    end
    box Audit PostgreSQL
        participant D as Inbox and audit entries
    end
    U->>A: Save draft under K
    A->>A: Authorize and validate
    A->>P: Look up K
    P-->>A: Miss
    A->>C: Check product and expected price
    C-->>A: Authoritative offer snapshot
    rect rgb(226, 242, 255)
        A->>P: BEGIN pgx.Tx
        A->>P: Claim scoped key K
        A->>P: Insert draft and bind result to E
        A->>P: River InsertTx for E
        A->>P: COMMIT
        P-->>A: Success
    end
    A-->>U: 201 with saved draft
    R->>P: Claim publication job
    R->>J: Publish E
    J--xR: Broker offline
    R->>P: Schedule retry
    Note over R,J: JetStream recovers
    R->>P: Claim again
    R->>J: orders.drafted.v1, E, original bytes
    J-->>R: PubAck, stream and sequence
    R->>P: Record job completion
    W->>J: Pull
    J-->>W: Deliver E
    rect rgb(225, 247, 232)
        W->>D: BEGIN pgx.Tx
        W->>D: Insert logical consumer and E
        W->>D: Insert audit entry
        W->>D: COMMIT
        D-->>W: Success
    end
    Note over W: SIGKILL before ACK
    Note over W,J: Restart with the same durable
    W->>J: Pull
    J-->>W: Redeliver E
    W->>D: Check Inbox and content
    D-->>W: Already applied and equal
    W->>J: DoubleAck
    J-->>W: ACK confirmed
    Note over D: One Inbox row and one audit effect
```

The broker may dispatch immediately after acceptance. Audit may commit before River records publication progress. The two transactions are the colored blocks. Every network operation lies outside them.

| Boundary | Evidence and remaining uncertainty | Next owner and independent check |
| --- | --- | --- |
| Validated request | No business decision yet | Orders checks current authority |
| Catalog reply | Process has a snapshot at lookup time. The offer may change | Orders validates ID, amount, currency, presence and revision |
| InsertTx returned | Uncommitted work can still disappear | Orders checks every write and commits |
| Orders COMMIT | Draft, result K and job E stand together within database durability | Query all three on the primary through a new connection |
| HTTP 201 | Caller received the historical snapshot. Delivery may still be pending | Retry K on another replica |
| Job claim | Attempt recorded. The handler may never start | Worker or maintenance leader checks job state |
| PubAck | Expected stream accepted E under its storage policy. Neither relay completion nor processing is implied | Relay verifies stream and sequence |
| River completed | Confirmed publication recorded. Stream may later expire | Orders checks job, content and confirmation evidence |
| Pull | Message delivered, no local decision implied | Audit validates the original record |
| Audit COMMIT | Inbox, effect and obligatory follow-up durable under local policy | Audit reads its own records |
| ACK | Broker records progress if received. A lost reply can leave the client unsure | Audit tolerates redelivery |
| Repeat | Matching receipt proves local application within the supported history | Audit compares content, skips the effect and acknowledges |

## Identity and authorization

The caller persists one key before sending and reuses it across intermediaries and retries. A deliberate second purchase with identical terms gets a new key. Use a unique `(tenant_id, principal_id, operation, idempotency_key)`, omitting tenant only in products without that boundary. Choose a stable business principal and authorize the acting principal on every attempt.

Check credentials and operation access before reading a protected body. Require one key, enforce size and strict input rules, then check resource access before disclosing a result or conflict. Compare normalized product, quantity, expected minor-unit amount, currency, offer revision and any other meaningful conditions using the saved comparison version. Preserve missing versus explicit zero. Transport metadata, trace, replica and retry time do not participate. Raw JSON equality cannot define business intent.

Return the original 201, draft ID, versioned response fields and business values on equality, even after an edit or expiry. A separate read supplies current state. The first example binds only accepted drafts. A stale price refused before acceptance, a validation error or a transient dependency failure leaves no receipt. If a product needs a final refusal to bind the key, explicitly store and replay that decision. An unknown commit must be reconciled before drawing any conclusion about the receipt.

The HTTP promise is semantic equality. Keep the historical representation version with the saved status and fields. [PostgreSQL JSONB](https://www.postgresql.org/docs/18/datatype-json.html) can change formatting and key order. An API promising byte equality would need the original body bytes and relevant response metadata. Event redelivery always preserves the original Protobuf bytes.

See [Orders](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/services/orders/README.md), the [request study](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/request-idempotency.md) and [Amazon's idempotent API experience](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/).

## HTTP outcomes for Orders

Keep the existing [web.OutcomeUnknown](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/internal/platform/web/json.go#L45-L47) and [Notes handler](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/tests/adoption/testdata/notes/services/notes/internal/handler/renamenotehandler.go) contract. The other distinctions below specify the new Orders endpoint. They leave existing Notes responses intact.

| Evidence | HTTP and problem code | Caller action |
| --- | --- | --- |
| Missing, repeated or malformed key | 400 `invalid_request` | Correct the request |
| K already bound to different terms | 422 `idempotency_payload_mismatch` | Resolve the earlier intent without disclosing its contents. Use a new key only for a deliberate new intent |
| Same intent verifiably in progress and the server elects to return early | 409 `idempotency_in_progress` | Back off and retry K |
| Stale expected entity revision | 409 `version_conflict` | Re-read and obtain a fresh business decision |
| Commit outcome uncertain, including a deadline after dispatch | 500 `outcome_unknown` | Reconcile only the original operation and K |
| Dependency unavailable before acceptance | 503 `dependency_unavailable` | Retry the same intent within budget |
| Deadline with a known absence of commit | 504 `timeout` | Retry the same intent where allowed |

Follow [IETF draft 09](https://datatracker.ietf.org/doc/html/draft-ietf-httpapi-idempotency-key-header-09) for the mismatch and in-progress distinction. For this fixture use one Structured Field String containing a nonzero UUID, for example `Idempotency-Key: "30000000-0000-4000-8000-000000000001"`. UUID is a local restriction. A generic lock timeout alone cannot establish that the same intent is running. Prefer waiting for the winner within budget. The [current problem writer](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/internal/platform/web/json.go#L16-L47) maps unknown statuses to 500 and has only one generic code for 409. Add an explicit supported mapping and exercise the mounted route before claiming these outcomes.

## Two replicas

```mermaid
sequenceDiagram
    participant A as Orders A
    participant B as Orders B
    participant C as Catalog
    participant P as Orders PostgreSQL
    A->>P: Look up K
    B->>P: Look up K
    P-->>A: Miss
    P-->>B: Miss
    A->>C: Check offer
    B->>C: Check offer
    A->>P: BEGIN and insert K
    P-->>A: Inserted
    B->>P: BEGIN and insert K ON CONFLICT DO NOTHING
    Note over B,P: Wait for A within the lock budget
    A->>P: Draft, receipt and InsertTx E
    A->>P: COMMIT
    P-->>B: Zero rows inserted
    B->>P: SELECT K in a new statement
    P-->>B: Winning decision
    alt Same intent
        B->>B: Return saved result
    else Different intent
        B->>B: Return 422 idempotency_payload_mismatch
    end
```

Both may call Catalog. A distributed lock for those reads buys no additional write safety. If A rolls back, B can win. The first arrival can lose. Under [PostgreSQL Read Committed](https://www.postgresql.org/docs/18/transaction-iso.html) a conflict can involve a row invisible to the insert's snapshot. Use a subsequent statement to read the committed winner. End the loser's empty transaction. A lock timeout or unexpectedly missing row leaves a retryable or unresolved outcome under the same key.

## Replay during a peer outage

```mermaid
sequenceDiagram
    actor U as Buyer
    participant B as Orders B
    participant P as Orders PostgreSQL
    participant C as Catalog
    Note over C: Catalog unavailable
    U->>B: Repeat K
    B->>B: Check current authorization
    B->>P: Read K
    P-->>B: Saved snapshot
    B->>B: Compare intent
    B-->>U: Original result
    U->>B: New K2
    B->>P: Read K2
    P-->>B: Miss
    B->>C: Check authoritative offer
    C--xB: Unavailable
    B-->>U: Bounded 503
```

Perform the first lookup locally before any volatile dependency or new-work quota. On a miss, check Catalog outside the transaction only if time remains to persist and reply. If it fails, one more local lookup within budget may find a concurrent winner. Keep a mixed replay/write route reachable during a peer outage. Reserve capacity by bounding concurrent Catalog calls and avoid a route-wide dependency breaker. [The existing peer client](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/internal/platform/peer/client.go) already dials nonblocking, disables client retries and reserves caller time. [Quotes readiness](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/services/quotes/internal/svc/servicecontext.go) requires its peer. Copying that readiness into Orders would remove usable replicas.

If Catalog returns price 100 at revision 7, changes to 110 at revision 8 and Orders commits 100, the draft preserves the checked snapshot. Placement may require a new check. A current-at-commit price requires a Catalog promise such as a binding quote with validity terms or participation by that authority. A local revision cannot validate a remote price. See [optimistic locking](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/patterns/research/optimistic-locking.md#when-another-service-owns-the-price).

## Winning transaction

| Owned data | Required facts |
| --- | --- |
| `app.order_draft` | ID, buyer, accepted snapshot, state, revision and expiry deadline when scheduled |
| `app.draft_request` | Scoped unique key, meaningful input, comparison version, reply, draft ID, unique event binding and independent integrity evidence |
| `app.river_job` | Queue, versioned kind, immutable args, attempts, state and schedule |
| Other `app.river_*` objects | River maintenance, queues and leadership |
| Recovery decisions | Operation identity, reason, authority, actor and outcome |

A job ID can help diagnosis. Keep the event binding readable after normal job cleanup. Avoid a long-lived foreign key that blocks cleanup. Follow the [Notes adapter](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/tests/adoption/testdata/notes/services/notes/internal/repository/rename.go). This outline omits Go syntax and return plumbing.

```text
begin Read Committed on one native pgx.Tx
claim the scoped key with INSERT ... ON CONFLICT DO NOTHING
if loser
    select the committed receipt in the next statement
    compare intent, roll back the empty attempt, return snapshot or conflict
if winner
    insert the draft under the relevant domain constraints
    allocate E once and encode the event from the accepted state
    call River InsertTx on that same tx with the publication queue
    require a newly inserted job for the promised obligation
    finish the receipt with the saved outcome, E and optional job reference
    commit and classify the outcome
```

Check each operation, including encoding. Roll back on any pre-commit error with a fresh bounded cleanup context. No participant may finish on the pool. Check whether an enqueue-only client built with [riverpgxv5.New(nil)](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/river_pgx_v5_driver.go#L48-L65) can enforce the transaction-only path. It disables standalone insertion and startup. The business constraint elects the winner independently of River job uniqueness.

One job already stores the publication obligation. A second event table would need corresponding status, repair and cleanup rules. The [reversal conditions](README.md#alternatives-and-reversal-conditions) identify when that cost is warranted.

## Lost COMMIT reply

A successful commit with a lost reply and a failed send of COMMIT can look alike. Use the [pgx transaction contract](https://github.com/jackc/pgx/blob/v5.13.0/tx.go) and the existing failure classification. Keep service-specific constraint names in the adapter. Distinguish proven abort, transient failure and unknown outcome.

On uncertainty, use a fresh connection to the authoritative primary and reauthorize the lookup under K. A miss can race an in-flight commit. Re-enter only through the same unique key. Never invent another identity, trust a cache or treat a lagging replica as evidence of abort. Stop automatic reconstruction after loss of history and [reconcile surviving records](recovery.md).

Use [the Orders mapping](#http-outcomes-for-orders) whenever a reply can still be sent. A deadline alone cannot justify switching an ambiguous commit to 504. Define a retry horizon before deleting receipts. After forgetting K, a late attempt can become a fresh purchase. Beyond the safe window use a domain uniqueness backstop or explicit reconciliation.
