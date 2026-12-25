# Invitations

Administrators create invitations via `POST /v1/invitations` (`201` returns ID and location); permitted callers read via `GET /v1/invitations/:id`. See the [client contract](../../docs/contracts/invitations.md) for credentials, headers, errors, and retry rules.

## Trace one write

1. [server.go](internal/app/server.go) opens the pool and issuer trust, verifies startup grants, and mounts [routes.go](internal/handler/routes.go); [invitations.go](internal/handler/invitations.go) authorizes the action before reading the body.
2. [postgres.go](internal/svc/postgres.go) verifies membership inside the write transaction, committing invitation, replay receipt, and selected obligation atomically.
3. On a lost reply, retry with the same account, team, operation key, and exact email spelling. [replay.go](internal/svc/replay.go) rechecks current access to the original invitation before returning the response or an intent conflict; revoked callers cannot recover saved results.
4. [invitation.go](internal/svc/invitation.go) applies visibility rules: after read admission, hidden and missing invitations both return `404`.

## Choose a command

| Variant | Recorded on accepted write | Product supplies |
| --- | --- | --- |
| [Base](cmd/api/) | Invitation and receipt | Account admin, membership policy, retention, delivery rules |
| [Jobs](jobs/) | + mail delivery row and River mail job | [worker.yaml](jobs/cmd/worker/worker.yaml), sender domain, Resend API key, templates |
| [Events](events/) | + Outbox obligation and publication job | Relay, stream/consumer config, subscriber and its DB |

Follow one [copy recipe](../../docs/development/README.md#take-the-protected-operation). Both extensions own migration `00003`; combining them requires explicit product grants, SQL history, and verification. When HTTP entry and ownership live in separate services, copy [rpc/](rpc/README.md) with [delegation](../../internal/platform/delegation/README.md). [browser-confirm](../browser-confirm/) demonstrates a separate action, `POST /v1/confirm`.

## Change and check

- Recipient rules: edit [email.go](internal/svc/email.go) and add allowed/rejected cases to [operation_test.go](internal/handler/operation_test.go).
- Wire changes: edit [invitations.api](invitations.api), run `just generate http` from the repo root, then `go test -race -count=1 ./examples/invitations/...`.
- Integration: run `just test-integration` for the [independent build](../../tests/adoption/invitations_adoption_test.go) and [integration tests](integration/), checking saved rows and caller responses across restart and revocation.
