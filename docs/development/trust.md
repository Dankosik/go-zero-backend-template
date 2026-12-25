# Trust and External Integrations Setup

[Development guide](README.md) · [Identity](../../internal/platform/identity/README.md) · [Delegation](../../internal/platform/delegation/README.md) · [PostgreSQL](../../internal/platform/postgres/README.md) · [Migrate](../../internal/platform/postgres/migrate/README.md) · [Mail](../../internal/platform/mail/README.md) · [Release handoff](../decisions/007-release.md)

Each process mounts only its own credentials (e.g. Invitations HTTPS API needs server cert, OIDC Bearer trust, and PostgreSQL runtime role; its Jobs API enqueues mail without a provider key).

## What each process needs

| Process | Entry point & sample | Required trust & secret inputs | Not required |
| --- | --- | --- | --- |
| Protected API | [Invitations](../../examples/invitations/cmd/api/invitations.yaml), [Booking](../../examples/booking/cmd/api/booking.yaml) | `TLS.{CertFile,KeyFile}`, `Identity.{Issuer,CAFile,ClientID,Audience}`, `Postgres.{Address,Database,User,PasswordFile,CAFile,MaxConns}` | RPC mTLS, broker, browser keys, mail keys |
| Local mail worker | [Invitations](../../examples/invitations/jobs/cmd/worker/worker.yaml), [Booking](../../examples/booking/jobs/cmd/worker/worker.yaml) | `Postgres.*` (`<service>_worker`), `Mail.{BaseURL,AccountID,APIKeyFile,From}` (+ `Mail.CAFile` for private TLS stub) | `Identity`, HTTPS cert, `OperatorMail`, RPC, broker |
| One-shot migrator | [Invitations](../../examples/invitations/jobs/cmd/migrate/main.go), [Booking](../../examples/booking/jobs/cmd/migrate/main.go) | Env: `DATA_ADDRESS`, `DATA_CA_FILE`, `DATA_PASSWORD_FILE` (DB `<owner>` and role `<owner>_migrator` fixed in binary) | YAML, `PG*`, `Identity`, `Mail`, RPC |
| One-shot mail recovery | [`resendcmd.Config`](../../internal/platform/mail/recover/resendcmd/command.go) | `Postgres.*`, `Operator`, private `ApprovalFile`; `Mail` only for local hash/scope inspect or `retry_idempotent`; `OperatorMail` only for `confirm_accepted` + `require_provider_check: true` | `Identity`, HTTPS cert; never mount `OperatorMail` in worker |
| Service-only RPC | [mail-source](../../examples/invitations/events/cmd/mail-source/source.yaml), [split worker](../../examples/invitations/events/mail/cmd/worker/worker.yaml) | Server: `RPC.TLS.{CAFile,CertFile,KeyFile}`, `RPC.AllowedPeers`. Client: `Source.{Target,ServerName,TimeoutMillis}`, `WorkloadTLS.{CAFile,CertFile,KeyFile}` | OIDC user token, `delegation` |
| Delegated RPC | [Booking](../../examples/booking/rpc/portal/portal.go) → [RPC](../../examples/booking/rpc/server.go), [Invitations](../../examples/invitations/rpc/portal.go) → [RPC](../../examples/invitations/rpc/server.go) | Both: mTLS `WorkloadTLS` + `Identity.TrustSource`. Caller: confidential OAuth2 `ClientID`/`ClientSecret`, target `Audience`/`AudienceScope`. Receiver: `Audience`, peer-to-`ClientID`/method policy | Shared DB password, forwarded `Authorization`/cookie |

## Short setup route

Use [Invitations Jobs](../../examples/invitations/jobs/README.md) (`jobs/cmd/migrate` + `jobs/cmd/api`; base `cmd/api` returns `201` without queueing mail). Automated check ([`trust_config_test.go`](../../examples/invitations/integration/trust_config_test.go): disposable PG, local JWKS + mail stub, denial → enrollment → success → key rotation):

```sh
go test -race -count=1 -tags=integration -run '^TestInvitationTrustConfigAndLifecycle$' ./examples/invitations/integration
```

### 1. Provision PostgreSQL and run migrations

On an empty [PostgreSQL 18.7](../../internal/platform/postgres/README.md) cluster, run [`deploy/postgres.sql`](../../deploy/postgres.sql) as admin (keep `PG*` out of app/migrator env):

```sh
psql -X -d postgres -v owner=invitations -v roles=app,worker -f deploy/postgres.sql
```

Set distinct SCRAM-SHA-256 passwords for `invitations_migrator`, `invitations_app`, and `invitations_worker`, keeping runtime `CONNECT` revoked. Run from `examples/invitations` so both `migrations/` and `jobs/migrations/` load ([migrate README](../../internal/platform/postgres/migrate/README.md)):

```sh
DATA_ADDRESS="postgres.test:5432" \
DATA_CA_FILE="/config/ca.crt" \
DATA_PASSWORD_FILE="/config/migrator_password" \
go -C examples/invitations run ./jobs/cmd/migrate
```

After exit `applied=<n>`, grant runtime access:

```sql
GRANT CONNECT ON DATABASE invitations TO invitations_app, invitations_worker;
```

### 2. Mount trust bundles and secret files

Use regular files (or symlinks to regular files, e.g. container secret mounts):

* **Private CA files** (`Identity.CAFile`, `Postgres.CAFile`, `RPC.TLS.CAFile`, `WorkloadTLS.CAFile`, `Telemetry.CAFile`): mandatory PEM; `"system"` rejected.
* **Resend CA** (`Mail.CAFile`, `OperatorMail.CAFile`): optional — omit for `https://api.resend.com` (OS roots), set PEM CA for local/staging stubs.
* **Single-line secrets** (`PasswordFile`, `APIKeyFile`, client secrets): [`secretfile.Read`](../../internal/platform/secretfile/secret.go) — one non-blank line, optional trailing LF/CRLF, no NUL or embedded breaks.
* **Permissions:** No global file-mode policy or rotation daemon (orchestrators set mount modes, e.g. `0400`/`0440` with runtime group). Only operator `ApprovalFile` is enforced by [`recovery`](../../internal/platform/recovery/approval.go): zero group/other bits (`0400` or `0600`).

### 3. Configure and verify the protected API

From [`invitations.yaml`](../../examples/invitations/cmd/api/invitations.yaml) (or [`booking.yaml`](../../examples/booking/cmd/api/booking.yaml)), set environment-owned values:

* `ListenOn` (explicit `IP:port`), `TeamID` (product tenant UUID).
* `Identity.Issuer`: canonical lowercase HTTPS URL (`https://<host>[:port]/realms/<realm>` — no trailing slash, query, fragment, leading-zero port, wildcard, multicast, or 4-in-6 IP); TLS 1.3; redirects and `HTTP_PROXY`/`HTTPS_PROXY` ignored; requires `typ=at+jwt`, `alg=RS256`, `kid` ([identity README](../../internal/platform/identity/README.md#check-issued-tokens)).
* `Postgres.Address`: canonical `host:port` matching server cert SAN (`verify-full`).

Mount at `/config/invitations.yaml`; start API only (worker stopped):

```sh
go -C examples/invitations run ./jobs/cmd/api -f /config/invitations.yaml
```

Verify probes (`200`) and call with a [realm access token](../../internal/platform/identity/README.md#check-issued-tokens) (`client_id=team-web`, `aud=team-api`, scopes `invitations.get invitations.create`; keep `ACCESS_TOKEN` private with tracing off):

```sh
curl -fsS -w '%{http_code}\n' --cacert /config/server-ca.crt https://127.0.0.1:8443/livez
curl -fsS -w '%{http_code}\n' --cacert /config/server-ca.crt https://127.0.0.1:8443/readyz

create_invitation() {
  printf 'Authorization: Bearer %s\n' "$ACCESS_TOKEN" |
    curl -sS -i --cacert /config/server-ca.crt --header @- \
      -H 'Idempotency-Key: "550e8400-e29b-41d4-a716-446655440000"' \
      -H 'Content-Type: application/json' \
      -d '{"email":"alice@example.test"}' \
      https://127.0.0.1:8443/v1/invitations
}
create_invitation
```

Expect `403 forbidden` and zero rows across all four tables (re-run after write):

```sql
SELECT (SELECT count(*) FROM app.invitations) AS invitations,
       (SELECT count(*) FROM app.request_receipt) AS receipts,
       (SELECT count(*) FROM app.mail_deliveries) AS deliveries,
       (SELECT count(*) FROM app.river_job) AS jobs;
```

Enroll the test identity (substitute actual `iss`/`sub`; use product enrollment outside examples):

```sql
WITH linked AS (
    INSERT INTO app.invitation_accounts (issuer, subject, account_id)
    VALUES ('https://127.0.0.1:9443/realms/test', 'employee', '20000000-0000-4000-8000-000000000001')
    RETURNING account_id
)
INSERT INTO app.team_members (team_id, account_id, active, can_invite, can_read_invitations)
SELECT '10000000-0000-4000-8000-000000000001', account_id, true, true, true FROM linked;
```

Re-run `create_invitation` → `201 Created`, all four counts `= 1`, and one pending delivery paired with `mail_send_v1` (`river_job_id` set by worker later):

```sql
SELECT i.id, d.delivery_id, j.id AS job_id
FROM app.invitations i
JOIN app.mail_deliveries d ON d.source_id = i.id
JOIN app.river_job j ON j.args->>'delivery_id' = d.delivery_id::text
WHERE d.status = 'pending' AND j.kind = 'mail_send_v1' AND j.queue = 'mail';
```

### 4. Configure and verify the mail worker and operator recovery

From [`worker.yaml`](../../examples/invitations/jobs/cmd/worker/worker.yaml) (or [Booking](../../examples/booking/jobs/cmd/worker/worker.yaml)):

* `Mail.BaseURL`: `https://api.resend.com` (prod, omit `Mail.CAFile`) or `https://<local-stub>:<port>` + `Mail.CAFile`.
* `Mail.AccountID`: `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`; forms `dedupe_scope = resend|<normalized_base_url>|<account_id>` — keep constant across key rotations.
* `Mail.APIKeyFile`: **`sending_access` key only** (never operator read/full-access key); `Mail.From` (optional `Mail.ReplyTo`): verified sender.

Start `go -C examples/invitations run ./jobs/cmd/worker -f /config/worker.yaml` against a local HTTPS stub; confirm `app.mail_deliveries.status = 'accepted'` and `app.river_job.state = 'completed'`.

Read-only inspection (`recover.yaml`; optional `Mail` for local hash/scope check; omit `OperatorMail`):

```yaml
Postgres:
  Address: postgres.test:5432
  Database: invitations
  User: invitations_worker
  PasswordFile: /config/worker_password
  CAFile: /config/ca.crt
  MaxConns: 2
Operator: oncall-1
ApprovalFile: /config/inspect.json
```

`/config/inspect.json` (strict JSON, private mode per [Step 2](#2-mount-trust-bundles-and-secret-files)):

```json
{
  "decision_id": "660e8400-e29b-41d4-a716-446655440000",
  "delivery_id": "<delivery-uuid>",
  "action": "inspect",
  "actor": "oncall-1",
  "reason": "verify read-only inspection"
}
```

Run `go -C examples/invitations run ./jobs/cmd/mail-recover -f /config/recover.yaml` (DB + local `Prepare`, zero HTTP sends). For `confirm_accepted` + `require_provider_check: true` (`GET /emails/{id}`), set `OperatorMail` (separate read-only Resend key) and omit `Mail`.

### 5. Optional internal RPC and delegation

Cross-service gRPC only ([Delegation](../../internal/platform/delegation/README.md)):

* **Service-only mTLS** ([mail-source](../../examples/invitations/events/cmd/mail-source/source.yaml) + [worker](../../examples/invitations/events/mail/cmd/worker/worker.yaml)): leaf certs need a canonical lowercase DNS SAN (`endpoint.DNSName`) + EKU (`serverAuth`/`clientAuth`). `Source.Target` = dial `host:port`; `Source.ServerName` = exact TLS 1.3 server DNS SAN; `RPC.AllowedPeers` = exact client DNS SANs.
* **Delegated RPC** ([Booking](../../examples/booking/rpc/server.go), [Invitations](../../examples/invitations/rpc/server.go)): [`delegation.NewServer`](../../internal/platform/delegation/server.go) binds client DNS SANs to `ServiceOnly`/`RequiresUser` methods (`ServiceOnly`-only peers omit `ClientID`/user token; `RequiresUser` peers need a unique Keycloak `ClientID`; receiver holds issuer trust + own audience; caller uses [`delegation.NewExchanger`](../../internal/platform/delegation/exchanger.go)).

## Failure boundaries: startup, readiness and per-request

| Process | Input | Owner | Class | Observable failure | Safe fix |
| --- | --- | --- | --- | --- | --- |
| API | `TLS.*`, `Identity.*`, `Postgres.*` | App/infra | Syntax, missing file, `"system"` CA | Exit `1` (`configuration_invalid`, `identity_config`, `postgres_config`, `trust_unavailable`); no listener, 0 writes | Fix YAML/mount; restart |
| API | Bad issuer CA / JWKS down at start | Infra/IdP | Cold outage | [`web.NewProtected`](../../internal/platform/web/server.go) exits `1` (`trust_unavailable` / `startup_timeout`); no probes | Fix CA / restore issuer; restart |
| API | Bearer JWT (`aud`, `client_id`, `typ`, `alg`, `iss`, sig, exp) | IdP/token | Bad trust or profile | `401 unauthorized` (`WWW-Authenticate: Bearer`), 0 writes | Align Keycloak mappers (`at+jwt`); re-issue |
| API | Bearer `scope` / `app.team_members` / link | IdP/DB | Insufficient privilege | `403 forbidden`, 0 writes | Grant scope or membership |
| API | `Postgres` bad CA/password, non-primary, missing grant | Infra/DBA | Bad trust / DB privilege | Start exits `1` (`postgres_unavailable` / `postgres_target`). Runtime revocation → `/readyz` `503 unavailable` (`/livez` `200`), fail closed | Fix CA/password (restart) or grant (`/readyz` self-recovers) |
| API | JWKS refresh with cached keys | IdP avail | Slow/failed refresh | [`/readyz`](../../internal/platform/identity/bearer/bearer_test.go) waits `<= 250 ms` (`503` pending); unexpired cache still verifies known `kid` (`200`), unknown `kid` → `503`; past `MaxAge` (`1h` default) → `503` | Restore issuer; retries `1m` after prior attempt finishes (no restart) |
| Worker | `Postgres.*`, `Mail.*` | App/infra | Bad config, unreadable file, missing grants | Exit `1` pre-claim (`worker_config_invalid` / `job_access_check_failed` / `job_startup_failed`) | Fix YAML/files/grants; restart |
| Worker | Revoked `Mail.APIKeyFile` (`401`/`403`), bad `Mail.CAFile`, Resend `5xx` | Provider/infra | Bad trust/key or outage | Pre-accept → `retryable` (`uncertain_since IS NULL`, River retries); post-send uncertainty → `uncertain` / `needs_reconciliation` | Fix key/CA + restart; reconcile via `mail-recover` |
| RPC | `TLS.*`, `AllowedPeers`, `ServerName`, SAN/EKU | Service/PKI | Missing file, `"system"` CA, no DNS SAN, expired leaf, no signing CA | Construction fails pre-listen/dial; server rejects wildcard-only clients | Issue exact workload DNS SAN certs; restart |
| RPC | Bad CA, unlisted SAN, wrong `ServerName`, bad delegated `aud`/`azp` | PKI/IdP | Bad trust / peer privilege | Handshake `Unavailable` or interceptor `Unauthenticated`/`PermissionDenied`, 0 writes | Fix CA, `AllowedPeers`/`ServerName`, or exchange policy; restart if files changed |
| `mail-recover` | `ApprovalFile` group/other `!= 0`, `Operator`/`Actor` mismatch, missing `Mail`/`OperatorMail` | Operator | Config/perm error | Non-zero stderr exit, no JSON report, 0 DB/HTTP writes | Fix mode, actor, or config; re-run |

## Key, certificate and secret refresh

| Trust material | Effect timing | Rollback |
| --- | --- | --- |
| OIDC JWKS (`Identity.Issuer`) | Request/probe fetches `>= RefreshInterval` (`1m`) after prior attempt finishes; unknown `kid` → `401` until fetch. Publish both keys across all replicas before switching signers; keep old key until tokens expire. | Restore prior public key; verify refresh on every replica. |
| HTTPS `TLS.{CertFile,KeyFile}` | **Restart** (`web.NewProtected`). | Restore pair; roll. |
| Issuer `Identity.CAFile` | **Restart** (`identity.OpenTrust`): stage old+new PEM → roll → switch issuer cert → prune old CA in second roll. | Restore bundle with live CA; roll. |
| PostgreSQL `Postgres.{CAFile,PasswordFile}` | **Restart** (`pgxpool.Config`). | Restore CA/password; roll. |
| RPC mTLS `CAFile`/`CertFile`/`KeyFile` | [`rpctls`](../../internal/platform/peer/rpctls/tls.go) captures at construction (even pre-handshake). Roll overlapping CA bundles before leaf replacement. | Restore bundle + pair; rebuild ([Booking test](../../examples/booking/integration/trust_config_test.go)). |
| Resend `Mail.{APIKeyFile,CAFile}` | **Restart** (`resend.New`). Keep `BaseURL` + `AccountID` constant to preserve `dedupe_scope`. | Restore `sending_access` key (+ CA); restart. |
| Delegation / browser `ClientSecret` | **Restart** (startup-loaded). | Restore prior secret; roll. |
| Browser AEAD `Keys` / `ActiveKey` | **Two-phase roll:** add new ID to `Keys` everywhere → switch `ActiveKey` in second roll → prune old ID after expiry. | Switch `ActiveKey` back while keeping both IDs in `Keys`. |
| Telemetry `Telemetry.CAFile` | **Restart** (`telemetry.Start`). | Restore collector CA; roll. |
| One-shot (`migrate`, `mail-recover`) | **Every run** reads disk. | Point `-f`/`DATA_*` to verified files; re-run. |

## Verification commands and environment boundary

```sh
# Unit tests: trust config vs outage, JWKS rotation, bounded warm outage, RPC mTLS boundaries
go test -race -count=1 ./internal/platform/identity/bearer
go test -race -count=1 -run '^(TestProtectedPeer|TestRPCServerRejectsWildcardClient|TestRPCClientTrust)$' ./tests/contract
go test -race -count=1 ./internal/platform/peer/... ./internal/platform/secretfile/... ./internal/platform/tlsroots/... ./internal/platform/mail/recover/...

# Integration tests (disposable PostgreSQL + local JWKS / mock Resend / mTLS)
go test -race -count=1 -tags=integration -run '^(TestInvitationHTTPS|TestInvitationTrustConfigAndLifecycle|TestInvitationsDelegation|TestInvitationMailRecovery)$' ./examples/invitations/integration
go test -race -count=1 -tags=integration -run '^(TestBookingTrustLifecycle|TestBookingTrustConfigAndDelegation|TestBookingDelegation)$' ./examples/booking/integration
go test -race -count=1 -tags=integration ./tests/authentication
```

Real local Keycloak walkthrough: [`tests/authentication/keycloak/README.md`](../../tests/authentication/keycloak/README.md).

### What the live environment owner still verifies

Repo tests prove local parsing, fail-closed trust, JWKS caching/rotation, mTLS SAN matching, PostgreSQL TLS/grants, and mail worker/recovery transitions against fixtures or disposable Keycloak. Before production ([ADR 007](../decisions/007-release.md)), verify:

* **Keycloak:** live realm URL, `access.token.header.type.rfc9068=true`, audience/`client_id` mappers, Standard Token Exchange V2, refresh revocation, clock sync, cross-replica key rotation.
* **Mail:** verified Resend domain (SPF/DKIM/DMARC), separate `sending_access` vs read-only operator keys, staging sink, real inbox receipt.
* **PKI:** CA chains, SAN coverage (PostgreSQL, Keycloak, HTTPS, gRPC), renewal automation, staged CA-bundle rollouts.
* **Network & ingress:** TLS termination/pass-through, preserved `Host`/`Origin`/`Sec-Fetch-Site`, disabled credentialed CORS, private egress, ingress/collector redaction.
