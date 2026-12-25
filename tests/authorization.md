# Authorization and recovery

[HTTP contract](../docs/contracts/invitations.md) · [ADR 004](../docs/decisions/004-contracts.md) · [Delegation](../internal/platform/delegation/README.md) · [Adoption](../docs/development/README.md) · [Booking](../examples/booking/README.md)

Access, replay, portal-vs-owner validation order and RFC 8693 / mTLS delegation contracts are defined in [Invitations HTTP](../docs/contracts/invitations.md), [ADR 004](../docs/decisions/004-contracts.md) and [Delegation](../internal/platform/delegation/README.md). This suite verifies those contracts across unit, mounted HTTP, two-process RPC (`portal -> RFC 8693 -> mTLS -> owner RPC -> PostgreSQL`, see [Invitations RPC](../examples/invitations/rpc/README.md) and [Booking RPC](../examples/booking/rpc/README.md)) and disposable PostgreSQL layers (live Keycloak `26.8.3` runs in [Keycloak checks](authentication/keycloak/README.md)).

## Run the checks

Run local checks first from repo root; the second command needs Docker for [disposable PostgreSQL](fixtures/pgtest/cluster.go):

```sh
go test -count=1 -race ./examples/invitations/... ./examples/booking/... ./examples/rpc/... ./internal/platform/web ./internal/platform/peer ./internal/platform/identity/... ./internal/platform/delegation/...
go test -count=1 -race -p=1 -tags=integration -timeout 15m ./examples/invitations/integration/... ./examples/booking/integration/...
```

* **Harness:** [Mounted checks](../examples/invitations/integration/authorization_test.go) use a local issuer, signed tokens and the [HTTPS writer](../examples/invitations/internal/svc/postgres.go) from [durable Invitations](data.md#durable-invitations), with separate HTTP server/trust state per replica and separate DB pools for lost replies ([`trust_config_test.go`](../examples/invitations/integration/trust_config_test.go) checks live HTTPS/OIDC atomic enqueue and trust refusal; [`policy_test.go`](../examples/invitations/internal/svc/policy_test.go) supplies verified facts directly). Faults and synthetic identities are test-only ([test boundaries](README.md#test-ownership)).
* **Schema transition:** In [migrations](../examples/invitations/migrations/), `00002_authorization.sql` retires empty text-keyed `app.invitation` and creates UUID-keyed `app.invitations`; [`migrations_test.go`](../examples/invitations/integration/migrations_test.go) refuses migration on a populated `app.invitation` table (for existing data: stop writers, reconcile actor/resource/input/key/pending history and write a forward migration; never mix histories or fabricate receipts).

## Revocation and recovery

[`00002_authorization.sql`](../examples/invitations/migrations/00002_authorization.sql) grants the application `SELECT` on the five business columns of `app.team_members` and `UPDATE` only on generated constant `lock_anchor` (enables PostgreSQL row locking without letting the app mutate membership; only the membership owner edits/deletes rows). It also separates `(issuer, subject)` lookup from invitation access and grants receipt insert/lookup.

Inside [`RecheckCreateTx`](../examples/invitations/internal/svc/membership.go) (Read Committed, called before saving receipt and invitation in one transaction), if revocation commits first a waiting creator sees updated rights; if creation acquires the shared lock first, revocation waits until the transaction finishes and later checks observe revocation. Already-authorized coherent-snapshot replies may finish—never hold a transaction until the last network byte or promise this ordering across a remote rights service.

| Incident | Owner action and reopening condition |
| --- | --- |
| Missing grant or unreachable primary | Keep closed. Restore connectivity/minimal grants. Run `CheckMembership`, `CheckInvitations` and `idempotency.CheckReplay` under serving login at startup/readiness; verify one allowed + one denied request (`Ping` alone is insufficient). |
| Incorrect denial or mistaken revocation | Restore intended rule/membership without erasing later revocations. Inspect original outcome and retry within intact history using same scope, key and input; confirm one effect. |
| Unknown commit or lost HTTP response | Inspect independently; recover prior decision on another replica under current grants (one missing read cannot exclude an in-flight commit). |
| Incorrect disclosure | Disable affected op, preserve evidence, identify affected decisions under controlled access, fix rule and verify denial before reopening; owner decides compensation. |
| Incomplete membership or receipt history | Suspend auto-retries and writes; reconcile membership, decisions, rows and pending work with owner. Never delete receipts to retry or fall back to fixture identities. |

## Evidence by scenario

See [Invitations](../examples/invitations/), [RPC access](../examples/rpc/integration/) and [Booking](../examples/booking/integration/).

| Cases | Checks and distinguishing observations |
| --- | --- |
| A01–A02 | `TestChecksBeforeBody`, `TestInvitationAssembly`, `TestInvitationCaller`, `TestProtectedInvitation`: reject missing/ambiguous creds, bad profiles, lost verified context (integration error) pre-body. |
| A03–A08 | `TestProtectedInvitation`, `TestCurrentMembership`, `TestCreateInput`, `TestInvitationScope`, `TestInvitationReadiness`: deny out-of-scope pre-parse, outside domain post-decode; 1 effect; source error ≠ refusal. |
| G01–G07 | `TestInvitationVisibilityAfterAdmission`, `TestReadInputAndRouting`, `TestProtectedInvitation`: public headers/bodies, mid-request visibility flip, access restore, `SELECT` revoke. |
| R01–R04, R11 | `TestProtectedInvitation`, `TestLostInvitationReply`: token renewal, create-only revoke, hidden object, membership removal; recover original `201` + `Location` without extra write. |
| R05–R08 | `TestInvitationScope`, `TestAuthorizeReplay`, `TestInvitationReadiness`: key isolation, deleted original, response-version bump, revoked projection; expired ctx at DB adapter (backup loss needs manual reconciliation). |
| R09–R10 | `TestInvitationWinner`: concurrent equal/changed intents incl. hidden winner ([Orders](../examples/messaging/orders/integration/handler/) tests concurrent winner during Catalog failure). |
| T01–T04 | `TestMembershipRevocation`: both lock orders (`pg_blocking_pids`), rolled-back revocation, expired wait; independent conn checks row + receipt. |
| T05 | `TestLostInvitationReply/Commit` (withheld PG reply post-commit) and `/HTTP` (client disconnect post-commit): revocation, refusal and cross-replica recovery. |
| T06–T07 | `TestMembershipGrants`, `TestInvitationReadiness`: revoke each grant (`ready 503`, `live 200`), restore readiness, reject self-promotion. |
| S01–S05 | `TestServiceAccess` (local mTLS: bad identity, method refusal, `ServiceOnly`, Health, `RequiresUser` S02–S03); `TestInvitationsDelegation` (2 OS procs `portal -> RFC 8693 -> mTLS -> invitations-rpc -> PG` + replica: create/`GET` `Location`, `ServiceOnly`/`RequiresUser`, bad aud, peer mismatch, forged headers, startup `WriteReserve`, pre-commit `SQLSTATE 57014` -> `504 timeout`, `MaxConcurrent=1` -> `503`, lost commit -> `500 outcome_unknown`, membership/object/session revocation, recovery, redaction); `TestDelegationAdoption` (minimal module); `TestKeycloakDelegation` (Keycloak `26.8.3` V2). |
| B01–B03 | [`TestBookingAuthorization`, `TestBookingContention`, `TestBookingDelegation`](../examples/booking/integration/) (employee/manager authz, scoped keys, competing writes, cancel, revocation; 2nd delegated RPC consumer with room-list, `GET` `Location`, `409 conflict`, pre-commit `504`, overload `503`); `TestBookingReadiness` (revoke/restore read + lock grants). |
| D01–D02 | `TestProtectedInvitation`, `TestServiceAccess`, [`web/access_test.go`](../internal/platform/web/access_test.go): final logs, local spans, disabled logging ([export](../docs/patterns/observability.md), prod metrics, live provider and deployment separate). |
