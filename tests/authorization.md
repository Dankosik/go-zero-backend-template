# Authorization and recovery

[Client contract](../docs/contracts/invitations.md) · [Adoption](../docs/development/README.md) · [Decision](../docs/decisions/004-contracts.md) · [Booking](../examples/booking/README.md)

An invitation belongs to one team and its creator. A retry can recover a saved decision only while the caller can still create an invitation, invite the requested address and read the original invitation. A standalone read needs current read permission and visibility. Losing creation rights alone leaves that read available.

## Run the checks

From the repository root, run local checks first. The second command needs a Docker daemon for the [disposable database harness](fixtures/pgtest/cluster.go).

```sh
go test -count=1 -race ./examples/invitations/... ./examples/booking/... ./examples/rpc/... ./internal/platform/web ./internal/platform/peer ./internal/platform/identity/... ./internal/platform/delegation/...
go test -count=1 -race -p=1 -tags=integration -timeout 15m ./examples/invitations/integration/... ./examples/booking/integration/...
```

The [mounted checks](../examples/invitations/integration/authorization_test.go) use a local issuer, signed access tokens and the same [writer](../examples/invitations/internal/svc/postgres.go) as the [independent HTTPS process](data.md#durable-invitations). Each replica has a separate HTTP server and trust state. Lost-reply scenarios use separate database pools. The [HTTPS admission test](../examples/invitations/integration/https_test.go) observes one authentication event per admitted business request and checks recovery from trust and grant failures. Fault injection and synthetic identities belong to the tests. The product supplies its own access policy and deployment settings.

## Where access is decided

1. [Bind the caller](../examples/invitations/internal/svc/bearer.go) to an existing account by the verified issuer and subject. Configure one team per server. A new token for that account retains its scope only if the required permissions still hold. Neither a request header nor a body field can select another team. Keep identity links stable for the lifetime of a decision.
2. The direct HTTP handler applies [product rules](../examples/invitations/internal/svc/policy.go) before reading a protected body. The portal checks token scopes first and validates HTTP syntax locally. The owner checks current membership before processing the RPC. [TestInvitationsDelegation](../examples/invitations/integration/delegation_test.go) exercises both paths with malformed input. Check the permitted domain before consulting receipts. The sample preserves the submitted spelling when comparing intent.
3. For GET, [read the invitation and its current access facts together](../examples/invitations/internal/svc/invitation.go) on the primary. Disclose the result only to its authorized author. Once the action is admitted, a hidden or missing result has the same 404. Failure of the required source returns a technical error for either ID.
4. For a service boundary, [grant each method separately](../internal/platform/delegation/README.md). Bind each allowed mTLS client DNS identity to its unique expected Keycloak `ClientID` and explicit method grants (`ServiceOnly` or `RequiresUser`). A Health grant conveys no business permission. `ServiceOnly` rejects user credentials and application metadata; `RequiresUser` requires a verified delegated `at+jwt` exchanged via RFC 8693 (`delegation.Exchanger`) for the receiver's audience, rejects raw `Authorization`, cookies or forged headers, and binds `azp == client_id` to the authenticated mTLS peer before business code runs.

The [delegation unit cases](../examples/invitations/internal/svc/policy_test.go) supply verified facts directly, and [RPC delegation](../examples/invitations/rpc/README.md) plus [Booking RPC](../examples/booking/rpc/README.md) exercise the full network path across two OS processes (`portal -> RFC 8693 exchange -> mTLS -> owner RPC -> PostgreSQL`). The receiving service retains the user's account as principal, rechecks current resource and replay permissions in PostgreSQL, and never falls back to service-only privileges. Background workers remain independent of live user sessions. Real provider behavior is verified separately against pinned Keycloak 26.8.3 in [Keycloak delegation checks](authentication/keycloak/README.md).

## Handoff to the write owner

The [writer](../examples/invitations/internal/svc/postgres.go) owns the transaction. It keeps the [versioned receipt and resolver](../examples/invitations/internal/svc/replay.go) together. Version 1 stores the submitted email as a JSON string and the 201 body with the server ID. The handler builds the same relative Location from that ID. Keep receipts and their readers for the full life of this example. Before adding expiry, define the retry and restore windows and how to prevent expired keys from creating duplicate effects.

Use the [release history](../examples/invitations/migrations/) for a new product. The second migration retires access to the empty text-keyed `app.invitation` table and installs `app.invitations` with UUIDs. [Transition checks](../examples/invitations/integration/migrations_test.go) preserve populated data on refusal. For existing data stop writers, reconcile actor mappings, resource IDs, accepted inputs, keys and pending work, and design a forward migration against the actual ledger. Do not mix the histories or manufacture successful receipts from uncertain outcomes.

* Look up the full tuple of team UUID, account UUID, `invitations.create` and key on the primary. Only an absent **receipt** permits new work. Check external dependencies before opening the write transaction.
* For every found decision, decode the server ID using the response version. Call [AuthorizeReplay](../examples/invitations/internal/svc/replay.go) on the primary or the active transaction. Only then compare the versioned intent. Apply the same rule to the first read and the winner of a concurrent insert.
* Deny a missing or hidden original with 403 even for changed input. Return 422 only for a mismatch the caller may learn about. Stop on unreadable versions or a missing winner. Permission-source failure closes access.
* On a new write, call [RecheckCreateTx](../examples/invitations/internal/svc/membership.go) in Read Committed before saving the receipt or writing the business row. Pass the same transaction to every required effect. Roll back on refusal. Confirm commit before responding with 201. A lost commit acknowledgement retains `500 outcome_unknown` even if the request also timed out.

## Revocation and recovery

The [authorization migration](../examples/invitations/migrations/00002_authorization.sql) grants the application SELECT on the five business columns of `app.team_members`. PostgreSQL row locking also requires UPDATE on at least one column. The sole update grant covers a generated constant, `lock_anchor`. Only the membership owner changes or removes an authoritative row. The same migration separates issuer and subject lookup from invitation access and grants receipt insertion and lookup to the application.

When revocation commits first, a waiting creator must see the new rights. When creation holds the shared row lock first, revocation waits until the transaction finishes. Later access checks observe the committed revocation. A response already authorized against a coherent snapshot can finish. Never hold a transaction until the last network byte or promise this ordering across an independent remote rights service.

| Incident | Owner action and condition for reopening |
| --- | --- |
| Missing grant or unreachable primary | Keep access closed. Restore connectivity and minimal grants. Run `CheckMembership`, `CheckInvitations` and `idempotency.CheckReplay` under the serving login at startup and on readiness. Confirm both a permitted request and a denied request. A successful Ping is insufficient. |
| Incorrect denial or mistaken revocation | Restore the intended rule or membership without removing later revocations. Inspect the original outcome and retry within intact history using the same scope, key and input. Confirm one effect. |
| Unknown commit or lost HTTP response | Inspect independently. Recover the prior decision on another instance under current permissions. A single missing read cannot exclude a commit in flight. |
| Incorrect disclosure | Disable the affected operation. Preserve evidence, identify affected decisions under controlled access, correct the rule and verify denial before reopening. The product owner decides compensation for each obligation. |
| Incomplete membership or receipt history | Suspend automatic retries and writes. Reconcile membership, decisions, business rows and outstanding work with the owner. Never delete receipts to force a new attempt or fall back to fixture identities. |

## Evidence by scenario

The checks below identify the boundary each test observes. See [Invitations](../examples/invitations/), [RPC access](../examples/rpc/integration/) and [Booking](../examples/booking/integration/).

| Cases | Checks and distinguishing observations |
| --- | --- |
| A01–A02 | `TestChecksBeforeBody`, `TestInvitationAssembly`, `TestInvitationCaller`, `TestProtectedInvitation`. Reject missing or ambiguous credentials, invalid profiles and a lost verified context before reading. The last case is an integration error. |
| A03–A08 | `TestProtectedInvitation`, `TestCurrentMembership`, `TestCreateInput`, `TestInvitationScope`, `TestInvitationReadiness`. Deny out-of-scope callers before parsing. Reject an outside address after decoding. Permit one matched effect and distinguish source failure from refusal. |
| G01–G07 | `TestInvitationVisibilityAfterAdmission`, `TestReadInputAndRouting`, `TestProtectedInvitation`. Compare public headers and bodies, change visibility between admission and read, restore access and remove SELECT. |
| R01–R04, R11 | `TestProtectedInvitation`, `TestLostInvitationReply`. Renew tokens, revoke just creation, hide just the object or remove membership. Restore the original 201 and Location without another write. |
| R05–R08 | `TestInvitationScope`, `TestAuthorizeReplay`, `TestInvitationReadiness`. Isolate equal keys, delete the original, change the response version and remove projection access. The expired context is checked at the database adapter. Loss of backup history requires manual reconciliation. |
| R09–R10 | `TestInvitationWinner`. Check concurrent equal and changed intents, including a hidden winner. [Orders](../examples/messaging/orders/integration/handler/) separately exercises a concurrent winner during Catalog failure. |
| T01–T04 | `TestMembershipRevocation`. Observe both lock orders via `pg_blocking_pids`, a rolled-back revocation and an expired wait. Check the invitation and receipt from an independent connection. These are transaction checks. |
| T05 | `TestLostInvitationReply/Commit` withholds the PostgreSQL reply after a visible commit. `/HTTP` disconnects the client after a confirmed commit. Both exercise revocation, refusal and recovery on another server. |
| T06–T07 | `TestMembershipGrants`, `TestInvitationReadiness`. Remove each required privilege, observe ready 503 and live 200, restore readiness and reject self-promotion. |
| S01–S05 | `TestServiceAccess` uses real local mTLS for wrong identities, method refusal, `ServiceOnly` access, Health and verified `RequiresUser` delegation (S02 and S03). `TestInvitationsDelegation` exercises two real OS processes (`portal -> RFC 8693 -> mTLS -> invitations-rpc -> PostgreSQL`) plus a second replica across allowed creation and `GET` on the returned `Location`, `ServiceOnly` vs `RequiresUser` refusals, wrong audience, peer mismatch, forged headers, startup `WriteReserve` budget rejection, pre-commit `SQLSTATE 57014` (`504 timeout`), pre-handler overload (`MaxConcurrent=1` -> `503`), lost commit reply (`500 outcome_unknown`), membership/object/session revocation, recovery and redaction. `TestDelegationAdoption` proves independent minimal module adoption. `TestKeycloakDelegation` exercises the same mechanism against pinned Keycloak 26.8.3 Standard Token Exchange V2. |
| B01–B03 | [TestBookingAuthorization, TestBookingContention and TestBookingDelegation](../examples/booking/integration/) check employee and manager access, scoped keys, competing writes, cancellation, revocation and a second delegated RPC consumer reusing `delegation` + `peer` with Booking's room-list, `GET` on `Location`, `409 conflict`, pre-commit timeout `504` and overload `503` behavior. TestBookingReadiness withdraws and restores the serving role's read and locking grants. |
| D01–D02 | `TestProtectedInvitation`, `TestServiceAccess` and [web observations](../internal/platform/web/access_test.go) check final logs, local spans and disabled logging. [Export](../docs/patterns/observability.md), production metrics, live provider behavior and deployment require separate evidence. |
