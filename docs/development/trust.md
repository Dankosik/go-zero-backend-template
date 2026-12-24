# Trust and External Integrations Setup

[Development guide](README.md) · [Identity](../../internal/platform/identity/README.md) · [Delegation](../../internal/platform/delegation/README.md) · [PostgreSQL](../../internal/platform/postgres/README.md) · [Mail](../../internal/platform/mail/README.md) · [Release handoff](../decisions/007-release.md)

Configure the trust boundaries each process crosses. The Invitations HTTPS API needs a server certificate, OIDC Bearer trust and a PostgreSQL runtime role. The Jobs API can enqueue mail without a provider key.

## What each process needs

Each process loads its own configuration file or environment contract and holds only its own credentials.

| Process | Entry point and sample config | Required trust and secret inputs | Not required |
| --- | --- | --- | --- |
| Protected API | [Invitations API](../../examples/invitations/cmd/api/invitations.yaml), [Booking API](../../examples/booking/cmd/api/booking.yaml) | `TLS.{CertFile,KeyFile}`, `Identity.{Issuer,CAFile,ClientID,Audience}`, `Postgres.{Address,Database,User,PasswordFile,CAFile,MaxConns}` | RPC mTLS, broker, browser session keys, mail keys |
| Local mail worker | [Invitations worker](../../examples/invitations/jobs/cmd/worker/worker.yaml), [Booking worker](../../examples/booking/jobs/cmd/worker/worker.yaml) | `Postgres.*` (`<service>_worker`), `Mail.{BaseURL,AccountID,APIKeyFile,From}` (+ `Mail.CAFile` for a private TLS stub) | `Identity`, server HTTPS cert, `OperatorMail`, RPC, broker |
| One-shot migrator | [Invitations jobs migrate](../../examples/invitations/jobs/cmd/migrate/main.go), [Booking jobs migrate](../../examples/booking/jobs/cmd/migrate/main.go) | Env vars `DATA_ADDRESS`, `DATA_CA_FILE`, `DATA_PASSWORD_FILE` (database `<owner>` and role `<owner>_migrator` are fixed by the command) | YAML file, `PG*` env vars, `Identity`, `Mail`, RPC |
| One-shot mail recovery | [resendcmd.Config](../../internal/platform/mail/recover/resendcmd/command.go) | `Postgres.*`, `Operator`, `ApprovalFile` (`0400`/`0600`); add `Mail` only for local hash/scope inspect or `retry_idempotent`, or `OperatorMail` only for `confirm_accepted` with `require_provider_check: true` | `Identity`, server HTTPS cert; never mount `OperatorMail` in the worker |
| Service-only RPC server & client | [mail-source](../../examples/invitations/events/cmd/mail-source/source.yaml), [split mail worker](../../examples/invitations/events/mail/cmd/worker/worker.yaml) | Server: `RPC.TLS.{CAFile,CertFile,KeyFile}`, `RPC.AllowedPeers`. Client: `Source.{Target,ServerName,TimeoutMillis}`, `WorkloadTLS.{CAFile,CertFile,KeyFile}` | OIDC user token, `delegation` package |
| Delegated RPC caller & receiver | [Booking portal](../../examples/booking/rpc/portal/portal.go) → [Booking RPC](../../examples/booking/rpc/server.go), [Invitations portal](../../examples/invitations/rpc/portal.go) → [Invitations RPC](../../examples/invitations/rpc/server.go) | Both sides: mTLS `WorkloadTLS` + `Identity.TrustSource`. Caller adds confidential OAuth2 `ClientID`/`ClientSecret` and target `Audience`/`AudienceScope`. Receiver adds `Audience` and peer-to-`ClientID`/method policy | Shared database password, forwarded `Authorization` or cookie headers |

## Short setup route

Use [Invitations Jobs](../../examples/invitations/jobs/README.md) for a first write that also queues mail. Pair its [migrator](../../examples/invitations/jobs/cmd/migrate/main.go) with its [API](../../examples/invitations/jobs/cmd/api/main.go). The base `cmd/api` can return `201` without a mail job.

From the repository root with Go and Docker, run the [isolated setup check](../../examples/invitations/integration/trust_config_test.go). It provisions disposable PostgreSQL, uses local JWKS and mail servers, and checks a denial, enrollment, the same request succeeding and worker key rotation.

```sh
go test -race -count=1 -tags=integration -run '^TestInvitationTrustConfigAndLifecycle$' ./examples/invitations/integration
```

### 1. Provision PostgreSQL and run migrations

For a manual run, use an empty test installation of [PostgreSQL 18.7](../../internal/platform/postgres/README.md). From the repository root, run [postgres.sql](../../deploy/postgres.sql) as the database administrator against the intended cluster. Use a protected administrator connection for `psql` and keep `PG*` variables out of the application and migrator environment.

```sh
psql -X -d postgres -v owner=invitations -v roles=app,worker -f deploy/postgres.sql
```

Give `invitations_migrator`, `invitations_app` and `invitations_worker` distinct SCRAM-SHA-256 passwords over a protected channel. Keep runtime `CONNECT` revoked. Mount the migrator password and PostgreSQL CA, then run the Jobs migrator from `examples/invitations` so it sees both `migrations/` and `jobs/migrations/`.

```sh
DATA_ADDRESS="postgres.test:5432" \
DATA_CA_FILE="/config/ca.crt" \
DATA_PASSWORD_FILE="/config/migrator_password" \
go -C examples/invitations run ./jobs/cmd/migrate
```

After the migrator verifies both schemas and exits successfully with `applied=<n>`, grant runtime access as administrator.

```sql
GRANT CONNECT ON DATABASE invitations TO invitations_app, invitations_worker;
```

### 2. Mount trust bundles and secret files

Keep one regular file (or symlink to a regular file, such as a container secret mount) per secret or bundle:

* **Private CA files** (`Identity.CAFile`, `Postgres.CAFile`, `RPC.TLS.CAFile`, `WorkloadTLS.CAFile`, `Telemetry.CAFile`): always required, PEM certificates only, and `"system"` is always rejected.
* **Outbound Resend CA** (`Mail.CAFile`, `OperatorMail.CAFile`): optional. Omit it for `https://api.resend.com` to use OS system roots; set it to a private PEM CA file for local or staging HTTPS stubs.
* **Single-line secret files** (`PasswordFile`, `APIKeyFile`, client secret files): read through [`secretfile.Read`](../../internal/platform/secretfile/secret.go) (one non-blank line, optional trailing LF/CRLF, no NUL or embedded line breaks).
* **File permissions**: this template does **not** impose one global file-mode policy or automatic rotation daemon across all products. Host and container orchestrators own secret mount permissions (for example `0400` or `0440` with a shared runtime group). The only enforced file-mode rule is on operator `ApprovalFile`, which [`recovery`](../../internal/platform/recovery/approval.go) requires to have zero group/other bits (`0400` or `0600`).

### 3. Configure and verify the protected API

Start from [examples/invitations/cmd/api/invitations.yaml](../../examples/invitations/cmd/api/invitations.yaml) (or [examples/booking/cmd/api/booking.yaml](../../examples/booking/cmd/api/booking.yaml)). Replace these environment-owned fields:

* `ListenOn`, `TLS.CertFile`, `TLS.KeyFile`: explicit IP:port and server certificate/key.
* `TeamID`: product tenant UUID (Invitations).
* `Identity.Issuer`: canonical lowercase HTTPS realm URL (`https://<host>[:port]/realms/<realm>`, no trailing slash, no query/fragment, no leading-zero port, no wildcard/multicast/4-in-6 IP).
* `Identity.CAFile`: explicit issuer CA PEM file (TLS 1.3 required; redirects and ambient `HTTP_PROXY`/`HTTPS_PROXY` are ignored).
* `Identity.ClientID` and `Identity.Audience`: exact OIDC client and API resource audience (`typ=at+jwt`, `alg=RS256`, `kid` required).
* `Postgres.*`: canonical host:port (matched by PostgreSQL server certificate SAN under `verify-full`), runtime `_app` role, role password file and PostgreSQL CA file.

Use the example `TeamID` and issuer below or substitute your own values consistently. Mount the configured YAML at `/config/invitations.yaml`. Start only the Jobs API and leave the worker stopped until you have checked the queued job.

```sh
go -C examples/invitations run ./jobs/cmd/api -f /config/invitations.yaml
```

In another terminal, confirm both probes return `200`. Obtain an [access token](../../internal/platform/identity/README.md#check-issued-tokens) from the configured realm with `client_id=team-web`, `aud=team-api` and both scopes `invitations.get invitations.create`. Use the actual `iss` and `sub` from that identity in the enrollment step. Keep `ACCESS_TOKEN` in a private shell variable and disable command tracing.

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

Expect `403 forbidden` for a valid identity with no account link. As administrator in database `invitations`, check that all four counts are zero. Run this query again after the successful request.

```sql
SELECT (SELECT count(*) FROM app.invitations) AS invitations,
       (SELECT count(*) FROM app.request_receipt) AS receipts,
       (SELECT count(*) FROM app.mail_deliveries) AS deliveries,
       (SELECT count(*) FROM app.river_job) AS jobs;
```

Enroll the test identity in the configured team with both permissions. Replace the sample subject `employee` and issuer as needed. Use the product's authorized enrollment process outside this disposable example.

```sql
WITH linked AS (
    INSERT INTO app.invitation_accounts (issuer, subject, account_id)
    VALUES ('https://127.0.0.1:9443/realms/test', 'employee', '20000000-0000-4000-8000-000000000001')
    RETURNING account_id
)
INSERT INTO app.team_members (team_id, account_id, active, can_invite, can_read_invitations)
SELECT '10000000-0000-4000-8000-000000000001', account_id, true, true, true FROM linked;
```

Run `create_invitation` again with the same token, body and key. Expect `201 Created` with an invitation ID and all four counts equal to one. The query below must return that ID and one pending delivery with its `mail_send_v1` job. The worker sets `river_job_id` later.

```sql
SELECT i.id, d.delivery_id, j.id AS job_id
FROM app.invitations i
JOIN app.mail_deliveries d ON d.source_id = i.id
JOIN app.river_job j ON j.args->>'delivery_id' = d.delivery_id::text
WHERE d.status = 'pending' AND j.kind = 'mail_send_v1' AND j.queue = 'mail';
```

### 4. Configure and verify the mail worker and operator recovery

Start from [examples/invitations/jobs/cmd/worker/worker.yaml](../../examples/invitations/jobs/cmd/worker/worker.yaml) (or [examples/booking/jobs/cmd/worker/worker.yaml](../../examples/booking/jobs/cmd/worker/worker.yaml)):

* `Postgres.*`: use the dedicated `<service>_worker` role and password file.
* `Mail.BaseURL`: `https://api.resend.com` in production (omit `Mail.CAFile`), or `https://<local-stub>:<port>` with `Mail.CAFile` locally.
* `Mail.AccountID`: stable environment label (`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`). Combined with `BaseURL` to form `dedupe_scope = resend|<normalized_base_url>|<account_id>`. Keep it constant when rotating keys.
* `Mail.APIKeyFile`: **`sending_access` key only**. Never put an operator read or full-access key in `worker.yaml`.
* `Mail.From` (and optional `Mail.ReplyTo`): verified sender address.

For a local test, point the worker at a disposable HTTPS mail stub with its own CA. Start it with `go -C examples/invitations run ./jobs/cmd/worker -f /config/worker.yaml`. Confirm `app.mail_deliveries.status = 'accepted'` and `app.river_job.state = 'completed'` for the job checked above.

For one-shot inspection without triggering any outbound email send, write a recovery YAML (`Postgres`, `Operator`, JSON `ApprovalFile` mode `0400`/`0600`, and optional `Mail` for local hash/scope comparison — no `OperatorMail` needed):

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

With `/config/inspect.json` (mode `0600`, strict JSON):

```json
{
  "decision_id": "660e8400-e29b-41d4-a716-446655440000",
  "delivery_id": "<delivery-uuid>",
  "action": "inspect",
  "actor": "oncall-1",
  "reason": "verify read-only inspection"
}
```

Run `go -C examples/invitations run ./jobs/cmd/mail-recover -f /config/recover.yaml`. Inspection reads PostgreSQL and evaluates local `Prepare` rules without sending mail. Use `OperatorMail` with a separate read-only Resend key and omit `Mail` for `confirm_accepted` with `require_provider_check: true`. That check uses `GET /emails/{id}`.

### 5. Optional internal RPC and delegation

Only wire internal gRPC when a process crosses a service boundary:

* **Service-only mTLS** ([mail-source](../../examples/invitations/events/cmd/mail-source/source.yaml) + [mail worker](../../examples/invitations/events/mail/cmd/worker/worker.yaml)): every workload leaf certificate must carry at least one canonical lowercase DNS SAN (`endpoint.DNSName`) and the matching EKU (`serverAuth` or `clientAuth`). `Source.Target` is the dial `host:port`; `Source.ServerName` is the exact server DNS SAN verified in TLS 1.3; `RPC.AllowedPeers` lists the exact client DNS SANs.
* **Delegated RPC** ([Booking](../../examples/booking/rpc/server.go) and [Invitations](../../examples/invitations/rpc/server.go)) uses [`delegation.NewServer`](../../internal/platform/delegation/server.go) to grant methods per exact client DNS SAN. List each full method as `ServiceOnly` or `RequiresUser`. A peer with only `ServiceOnly` methods must omit `ClientID` and send no user token. If any method for that peer requires a user, configure a unique Keycloak `ClientID` for it. The receiver needs issuer trust and its own registered audience. The caller uses [`delegation.NewExchanger`](../../internal/platform/delegation/exchanger.go) for user calls.

## Failure boundaries: startup, readiness and per-request

Distinguish four failure classes across every integration:

| Process | Input parameter | Owner | Failure class | Observable failure | Safe fix |
| --- | --- | --- | --- | --- | --- |
| API | `TLS.{CertFile,KeyFile}`, `Identity.{Issuer,CAFile,ClientID,Audience}`, `Postgres.{Address,Database,User,PasswordFile,CAFile}` | App/infra config | Missing or invalid syntax / missing file / `"system"` CA | Startup exits `1` (`configuration_invalid`, `identity_config`, `postgres_config`, `trust_unavailable`); no listener opened, zero writes | Fix YAML or mount valid regular file and restart |
| API | Wrong issuer CA or unavailable JWKS on cold start | Infra/IdP trust | Cold outage | [`web.NewProtected`](../../internal/platform/web/server.go) checks trust before serving. Startup fails with `trust_unavailable` (or `startup_timeout` if the startup deadline wins). Neither probe is available. | Correct the CA or restore the issuer and start the API again |
| API | Bearer JWT (`aud`, `client_id`, `typ`, `alg`, `iss`, signature, expiry) | IdP client/token | Wrong trust or token profile | Per-request `401 unauthorized` (`WWW-Authenticate: Bearer`), zero DB rows written | Align Keycloak client/audience/`at+jwt` mapper; re-issue token |
| API | Bearer `scope` or `app.team_members` / account link | IdP scopes / DB data | Insufficient privilege | Per-request `403 forbidden`, zero DB rows written | Grant required scope or product membership |
| API | `Postgres` wrong CA / wrong password / non-primary / missing table or column grant | Infra/DBA | Wrong trust or insufficient DB privilege | Startup exits `1` (`postgres_unavailable` / `postgres_target`). If revoked after startup, `/readyz` flips to `503 unavailable` (`/livez` stays `200`) and requests fail closed | Restore CA/password (restart) or restore DB grant (`/readyz` recovers on next probe) |
| API | JWKS refresh with cached keys | IdP availability | Slow or failed refresh | [`/readyz`](../../internal/platform/identity/bearer/bearer_test.go) waits up to 250 ms and can return `503` while a fetch is pending. After a failed fetch, unexpired cached keys can verify known signatures and readiness can return `200` again. Unknown keys give `503` after failure. At `MaxAge` (1 hour by default), readiness and requests needing those keys return `503` until a successful fetch. | Restore the issuer. A request or probe can retry 1 minute after the previous attempt completes. No restart is required. |
| Worker | `Postgres.*` or `Mail.{BaseURL,AccountID,APIKeyFile,CAFile,From}` | App/infra config | Missing or invalid config / unreadable file / missing DB grants | Startup exits `1` before claiming jobs (`worker_config_invalid` / `job_access_check_failed` / `job_startup_failed`) | Fix YAML, mounted files or DB grants and restart |
| Worker | `Mail.APIKeyFile` revoked (`401`/`403`) or `Mail.CAFile` wrong / Resend `5xx` | Mail provider / infra | Wrong trust, bad key or outage | Pre-acceptance failures keep delivery `retryable` with `uncertain_since IS NULL` (River retries with backoff); post-send uncertainty marks `uncertain` / `needs_reconciliation` | Fix key/CA and restart worker; reconcile uncertain rows via `mail-recover` |
| RPC server / client | `TLS.{CAFile,CertFile,KeyFile}`, `AllowedPeers`, `ServerName`, leaf DNS SAN / EKU | Service/PKI config | Missing file, `"system"` CA, no canonical DNS SAN, expired leaf or no current signing CA | Construction fails before listening or dialing. A wildcard-only client using ordinary TLS is also refused by the server before dispatch. | Issue valid certificates with exact workload DNS SANs and restart |
| RPC server / client | Wrong CA, unlisted peer SAN, mismatched `ServerName`, or wrong delegated `aud`/`azp` | PKI / IdP delegation | Wrong trust or peer privilege | TLS handshake fails (`Unavailable`) or unary interceptor rejects (`Unauthenticated` / `PermissionDenied`) with zero downstream writes | Fix peer CA, `AllowedPeers`/`ServerName`, or Keycloak exchange policy; restart if files changed |
| `mail-recover` | `ApprovalFile` group/other bits (`!= 0`), mismatched `Operator`/`Actor`, missing `Mail` or `OperatorMail` for chosen action | Operator | Config or permission violation | Exits non-zero on stderr with no JSON report and zero DB mutations or HTTP sends | Fix approval file mode (`0400`/`0600`), actor, or config block and re-run |

## Key, certificate and secret refresh

The current implementation distinguishes **dynamic next-request refresh** from **startup-loaded files**:

| Credential or trust material | When a change takes effect | Rollback |
| --- | --- | --- |
| OIDC JWKS public signing keys (`Identity.Issuer`) | A verification or probe triggers a fetch once `RefreshInterval` (`1m`) has passed since the last attempt finished. An unknown `kid` after success gives `401` until another fetch. Publish both keys and verify propagation on every replica before switching signers. Retain the old key until its tokens expire. | Restore the previous trusted public key and verify a successful refresh on each replica. |
| HTTPS server `TLS.{CertFile,KeyFile}` | **Process restart required** (loaded once by `web.NewProtected`). Not picked up on new connections. | Restore previous cert/key files and roll processes. |
| Issuer `Identity.CAFile` | **Process restart required** (loaded once by `identity.OpenTrust`). Stage old + new CA in one PEM bundle, roll APIs, switch issuer cert, then prune old CA in a second roll. | Restore bundle containing the live issuer CA and roll processes. |
| PostgreSQL `Postgres.{CAFile,PasswordFile}` | **Process restart required** (loaded once into `pgxpool.Config`). Not picked up on new pool connections. | Restore previous CA bundle or password matching PostgreSQL role and roll processes. |
| RPC mTLS `CAFile`, `CertFile`, `KeyFile` | [Credentials](../../internal/platform/peer/rpctls/tls.go) capture files at construction. An existing client keeps them even on its first handshake after a change. Roll clients and servers with overlapping CA bundles before replacing leaf certificates. | Restore the previous trust bundle and valid pair, then rebuild clients and servers. [Booking](../../examples/booking/integration/trust_config_test.go) checks refusal and recovery. |
| Resend `Mail.APIKeyFile`, `Mail.CAFile` | **Process restart required** (loaded once by `resend.New`). Keeping `BaseURL` and `AccountID` unchanged preserves `dedupe_scope` across key rotation. | Restore previous valid `sending_access` key (and CA if private) and restart worker. |
| Delegation `ClientSecret`, browser `ClientSecret` | **Process restart required** (loaded once at startup). | Restore previous active client secret and roll processes. |
| Browser session AEAD `Keys` / `ActiveKey` | **Two-phase rolling restart**: add new key ID to `Keys` on all replicas first, then switch `ActiveKey` in a second roll; remove old key ID only after old sessions refresh/expire and prune. | Switch `ActiveKey` back to the prior key ID while keeping both IDs in `Keys` until rows roll back. |
| Telemetry `Telemetry.CAFile` | **Process restart required** (loaded once by `telemetry.Start`). | Restore previous collector CA bundle and roll processes. |
| One-shot commands (`migrate`, `mail-recover`) | **Every invocation** reads current files on disk. | Point `-f` or `DATA_*` at the previous verified files and re-run. |

## Verification commands and environment boundary

Run the targeted checks in the repository to verify config boundaries, JWKS rotation/outage, PostgreSQL TLS/grants, worker delivery and delegated mTLS:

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

To verify against a **real local Keycloak** instance (instead of the in-process JWKS simulator), follow [tests/authentication/keycloak/README.md](../../tests/authentication/keycloak/README.md) with an isolated disposable database.

### What the live environment owner still verifies

Local repository tests prove application config parsing, fail-closed trust boundaries, JWKS caching/rotation semantics, mTLS SAN matching, PostgreSQL TLS/role checks, and mail worker/recovery state transitions against local fixtures or a disposable Keycloak container. Before production release ([ADR 007](../decisions/007-release.md)), the environment owner must still verify:

* **Real Keycloak realm and client policies**: live realm URL, `access.token.header.type.rfc9068=true`, client audience and `client_id` mappers, Standard Token Exchange V2 policies, refresh revocation, clock synchronization, and key rotation across replicas.
* **Real mail domain and provider account**: verified Resend sending domain (SPF, DKIM, DMARC), separate `sending_access` worker key vs read-only operator key, synthetic/staging sink behavior, and confirmed inbox receipt on the target domain.
* **Certificates and PKI**: real issuing CA chains, SAN coverage for every PostgreSQL, Keycloak, HTTPS and gRPC DNS name, renewal automation and staged CA-bundle rollouts.
* **Network and ingress**: TLS termination or pass-through, preserved `Host`/`Origin`/`Sec-Fetch-Site` headers, disabled credentialed CORS, private egress/network policies to PostgreSQL, Keycloak, internal RPC peers and Resend, and log/telemetry redaction at ingress and collectors.
