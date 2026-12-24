# Trust and External Integrations Setup

[Development guide](README.md) · [Identity](../../internal/platform/identity/README.md) · [Delegation](../../internal/platform/delegation/README.md) · [PostgreSQL](../../internal/platform/postgres/README.md) · [Mail](../../internal/platform/mail/README.md) · [Release handoff](../decisions/007-release.md)

Configure only the trust boundaries a process actually crosses. A local HTTP API with PostgreSQL needs HTTPS server TLS, OIDC Bearer trust and a database runtime role; it needs no RPC certificates, broker credentials, browser session keys or mail API keys.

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

Use the existing YAML format and `-f` flag. Do not introduce a second config format, local auth bypass or custom IdP.

### 1. Provision PostgreSQL and run migrations

1. Provision the database and roles (`<service>_migrator`, `<service>_app`, and `<service>_worker` if using jobs) using [deploy/postgres.sql](../../deploy/postgres.sql). Assign distinct SCRAM-SHA-256 passwords over a protected channel. Keep runtime `CONNECT` revoked until migrations pass.
2. From the service directory containing `migrations/` and `verify.sql`, run the one-shot migrator with an explicit CA bundle (never `"system"`) and regular password file (the command runs `verify.sql` automatically before returning `applied=<n>`):

```sh
DATA_ADDRESS="postgres.test:5432" \
DATA_CA_FILE="/config/ca.crt" \
DATA_PASSWORD_FILE="/config/migrator_password" \
./invitations-migrate
```

3. Once migration and postcondition verification pass, grant `CONNECT` on the database to `invitations_app` and `invitations_worker`.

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

Start the API and verify probes, negative trust checks and a real authorized write:

```sh
./invitations -f /config/invitations.yaml

curl --cacert /config/server-ca.crt https://127.0.0.1:8443/livez
curl --cacert /config/server-ca.crt https://127.0.0.1:8443/readyz

curl --cacert /config/server-ca.crt \
  -H "Authorization: Bearer ${ACCESS_TOKEN}" \
  -H 'Idempotency-Key: "550e8400-e29b-41d4-a716-446655440000"' \
  -H "Content-Type: application/json" \
  -d '{"email":"alice@example.test"}' \
  https://127.0.0.1:8443/v1/invitations
```

Confirm:

* `201 Created` returns the invitation ID and commits `app.invitations`, `app.request_receipt`, and (in the jobs profile) `app.mail_deliveries` + `app.river_job`.
* Wrong audience or `typ=JWT` returns `401 unauthorized`; missing scope or revoked team member returns `403 forbidden`; missing/bad config exits `1` at startup with safe `phase=startup outcome=failed cause=...` diagnostics containing no paths, passwords, tokens or addresses.

### 4. Configure and verify the mail worker and operator recovery

Start from [examples/invitations/jobs/cmd/worker/worker.yaml](../../examples/invitations/jobs/cmd/worker/worker.yaml) (or [examples/booking/jobs/cmd/worker/worker.yaml](../../examples/booking/jobs/cmd/worker/worker.yaml)):

* `Postgres.*`: use the dedicated `<service>_worker` role and password file.
* `Mail.BaseURL`: `https://api.resend.com` in production (omit `Mail.CAFile`), or `https://<local-stub>:<port>` with `Mail.CAFile` locally.
* `Mail.AccountID`: stable environment label (`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`). Combined with `BaseURL` to form `dedupe_scope = resend|<normalized_base_url>|<account_id>`. Keep it constant when rotating keys.
* `Mail.APIKeyFile`: **`sending_access` key only**. Never put an operator read or full-access key in `worker.yaml`.
* `Mail.From` (and optional `Mail.ReplyTo`): verified sender address.

Start the worker (`./invitations-worker -f /config/worker.yaml`) and confirm `app.mail_deliveries.status = 'accepted'` and `app.river_job.state = 'completed'`.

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

Run `./invitations-mail-recover -f /config/recover.yaml`. Inspection reads PostgreSQL and evaluates local `Prepare` rules only — it makes **zero** `POST /emails` calls. Use a separate `OperatorMail` block (with a read-only Resend key, omitting `Mail`) only when executing `confirm_accepted` with `require_provider_check: true` (`GET /emails/{id}`, still zero `POST /emails` calls).

### 5. Optional internal RPC and delegation

Only wire internal gRPC when a process crosses a service boundary:

* **Service-only mTLS** ([mail-source](../../examples/invitations/events/cmd/mail-source/source.yaml) + [mail worker](../../examples/invitations/events/mail/cmd/worker/worker.yaml)): every workload leaf certificate must carry at least one canonical lowercase DNS SAN (`endpoint.DNSName`) and the matching EKU (`serverAuth` or `clientAuth`). `Source.Target` is the dial `host:port`; `Source.ServerName` is the exact server DNS SAN verified in TLS 1.3; `RPC.AllowedPeers` lists the exact client DNS SANs.
* **Delegated RPC** ([Booking portal](../../examples/booking/rpc/portal/portal.go) → [Booking RPC](../../examples/booking/rpc/server.go) and [Invitations portal](../../examples/invitations/rpc/portal.go) → [Invitations RPC](../../examples/invitations/rpc/server.go)): pair mTLS with [`delegation.NewExchanger`](../../internal/platform/delegation/exchanger.go) on the caller and [`delegation.NewServer`](../../internal/platform/delegation/server.go) on the receiver. Map each `AllowedPeers` mTLS DNS SAN to one unique Keycloak `ClientID`, require `Audience` to be the receiver's registered Keycloak client ID, and list each RPC method explicitly as `ServiceOnly` or `RequiresUser`.

## Failure boundaries: startup, readiness and per-request

Distinguish four failure classes across every integration:

| Process | Input parameter | Owner | Failure class | Observable failure | Safe fix |
| --- | --- | --- | --- | --- | --- |
| API | `TLS.{CertFile,KeyFile}`, `Identity.{Issuer,CAFile,ClientID,Audience}`, `Postgres.{Address,Database,User,PasswordFile,CAFile}` | App/infra config | Missing or invalid syntax / missing file / `"system"` CA | Startup exits `1` (`configuration_invalid`, `identity_config`, `postgres_config`, `trust_unavailable`); no listener opened, zero writes | Fix YAML or mount valid regular file and restart |
| API | `Identity.CAFile` (valid PEM, wrong CA) or `Identity.Issuer` unreachable on cold start | Infra/IdP trust | Wrong trust or cold outage | Startup exits `1` (`trust_unavailable`) if `web.NewProtected` readiness probe fails, or `/readyz` stays `503 unavailable` and Bearer calls return `503 dependency_unavailable` (`/livez` stays `200`) | Mount correct issuer CA bundle and restart, or wait for IdP recovery |
| API | Bearer JWT (`aud`, `client_id`, `typ`, `alg`, `iss`, signature, expiry) | IdP client/token | Wrong trust or token profile | Per-request `401 unauthorized` (`WWW-Authenticate: Bearer`), zero DB rows written | Align Keycloak client/audience/`at+jwt` mapper; re-issue token |
| API | Bearer `scope` or `app.team_members` / account link | IdP scopes / DB data | Insufficient privilege | Per-request `403 forbidden`, zero DB rows written | Grant required scope or product membership |
| API | `Postgres` wrong CA / wrong password / non-primary / missing table or column grant | Infra/DBA | Wrong trust or insufficient DB privilege | Startup exits `1` (`postgres_unavailable` / `postgres_target`). If revoked after startup, `/readyz` flips to `503 unavailable` (`/livez` stays `200`) and requests fail closed | Restore CA/password (restart) or restore DB grant (`/readyz` recovers on next probe) |
| API | OIDC issuer outage while JWKS cache is warm (`< MaxAge = 1h`) | IdP availability | Temporary outage | Known `kid`s keep working and `/readyz` stays `200` until `MaxAge`; unknown `kid`s return `503 dependency_unavailable`. Past `MaxAge`, `/readyz` returns `503` and all Bearer calls return `503`. Recovers automatically after `RefreshInterval` (`1m`) | Restore IdP; no API restart required |
| Worker | `Postgres.*` or `Mail.{BaseURL,AccountID,APIKeyFile,CAFile,From}` | App/infra config | Missing or invalid config / unreadable file / missing DB grants | Startup exits `1` before claiming jobs (`worker_config_invalid` / `job_access_check_failed` / `job_startup_failed`) | Fix YAML, mounted files or DB grants and restart |
| Worker | `Mail.APIKeyFile` revoked (`401`/`403`) or `Mail.CAFile` wrong / Resend `5xx` | Mail provider / infra | Wrong trust, bad key or outage | Pre-acceptance failures keep delivery `retryable` with `uncertain_since IS NULL` (River retries with backoff); post-send uncertainty marks `uncertain` / `needs_reconciliation` | Fix key/CA and restart worker; reconcile uncertain rows via `mail-recover` |
| RPC server / client | `TLS.{CAFile,CertFile,KeyFile}`, `AllowedPeers`, `ServerName`, leaf DNS SAN / EKU | Service/PKI config | Missing/invalid file, `"system"` CA, wildcard-only or uppercase leaf SAN, expired cert/CA | Startup exits `1` before listening or dialing | Issue valid leaf/CA cert with canonical DNS SAN and restart |
| RPC server / client | Wrong CA, unlisted peer SAN, mismatched `ServerName`, or wrong delegated `aud`/`azp` | PKI / IdP delegation | Wrong trust or peer privilege | TLS handshake fails (`Unavailable`) or unary interceptor rejects (`Unauthenticated` / `PermissionDenied`) with zero downstream writes | Fix peer CA, `AllowedPeers`/`ServerName`, or Keycloak exchange policy; restart if files changed |
| `mail-recover` | `ApprovalFile` group/other bits (`!= 0`), mismatched `Operator`/`Actor`, missing `Mail` or `OperatorMail` for chosen action | Operator | Config or permission violation | Exits non-zero on stderr with no JSON report and zero DB mutations or HTTP sends | Fix approval file mode (`0400`/`0600`), actor, or config block and re-run |

## Key, certificate and secret refresh

The current implementation distinguishes **dynamic next-request refresh** from **startup-loaded files**:

| Credential or trust material | When a change takes effect | Rollback |
| --- | --- | --- |
| OIDC JWKS public signing keys (`Identity.Issuer`) | **Next request or `/readyz` after `RefreshInterval` (`1m`)** — no restart. Publish old + new `kid` together and wait at least `1m` before signing with the new key (within `RefreshInterval` after a successful fetch, an unknown `kid` returns `401` rather than forcing an extra fetch). Keep old key published until issued tokens expire. | Re-publish the previous active key in Keycloak JWKS and wait `>= 1m` (or restart replicas if immediate eviction is needed). |
| HTTPS server `TLS.{CertFile,KeyFile}` | **Process restart required** (loaded once by `web.NewProtected`). Not picked up on new connections. | Restore previous cert/key files and roll processes. |
| Issuer `Identity.CAFile` | **Process restart required** (loaded once by `identity.OpenTrust`). Stage old + new CA in one PEM bundle, roll APIs, switch issuer cert, then prune old CA in a second roll. | Restore bundle containing the live issuer CA and roll processes. |
| PostgreSQL `Postgres.{CAFile,PasswordFile}` | **Process restart required** (loaded once into `pgxpool.Config`). Not picked up on new pool connections. | Restore previous CA bundle or password matching PostgreSQL role and roll processes. |
| RPC mTLS `CAFile`, `CertFile`, `KeyFile` | **Process restart required** (loaded once by `rpctls.TLS.Credentials`). Not picked up on new connections. Stage old + new CAs in `CAFile` before rotating leaf certs. | Restore previous CA bundle / leaf keypair and roll processes. |
| Resend `Mail.APIKeyFile`, `Mail.CAFile` | **Process restart required** (loaded once by `resend.New`). Keeping `BaseURL` and `AccountID` unchanged preserves `dedupe_scope` across key rotation. | Restore previous valid `sending_access` key (and CA if private) and restart worker. |
| Delegation `ClientSecret`, browser `ClientSecret` | **Process restart required** (loaded once at startup). | Restore previous active client secret and roll processes. |
| Browser session AEAD `Keys` / `ActiveKey` | **Two-phase rolling restart**: add new key ID to `Keys` on all replicas first, then switch `ActiveKey` in a second roll; remove old key ID only after old sessions refresh/expire and prune. | Switch `ActiveKey` back to the prior key ID while keeping both IDs in `Keys` until rows roll back. |
| Telemetry `Telemetry.CAFile` | **Process restart required** (loaded once by `telemetry.Start`). | Restore previous collector CA bundle and roll processes. |
| One-shot commands (`migrate`, `mail-recover`) | **Every invocation** reads current files on disk. | Point `-f` or `DATA_*` at the previous verified files and re-run. |

## Verification commands and environment boundary

Run the targeted checks in the repository to verify config boundaries, JWKS rotation/outage, PostgreSQL TLS/grants, worker delivery and delegated mTLS:

```sh
# Unit tests: trust config vs outage, JWKS rotation, bounded warm outage, RPC mTLS boundaries
go test -race -count=1 -run '^(TestTrustRejectsIncompleteSettings|TestOpenTrustDistinguishesConfigFromProviderOutage|TestKeyRotationReplacesAllWarmProfiles|TestKeyOutageHasBoundedTrustAndColdRecovery|TestTrustIgnoresAmbientProxy)$' ./internal/platform/identity/bearer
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
