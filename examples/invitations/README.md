# Invitations

An administrator creates an invitation with `POST /v1/invitations`. A 201 response includes its ID and location. A permitted caller can read it at `GET /v1/invitations/:id`. See the [client contract](../../docs/contracts/invitations.md) for credentials, headers, errors and retry rules.

## Trace one write

1. The [HTTPS server](internal/app/server.go) opens the pool and issuer trust, checks startup access and mounts the [generated routes](internal/handler/routes.go). The [handler](internal/handler/invitations.go) checks the action before reading the body.
2. The [writer](internal/svc/postgres.go) checks membership in the transaction that records the decision. An accepted write saves an invitation, its replay receipt and any selected obligation together.
3. After a lost reply, retry with the same account, team, operation key and exact email spelling. [Replay](internal/svc/replay.go) rechecks current access to the original invitation before disclosing the response or an intent conflict. A revoked caller cannot recover the saved result.
4. The [reader](internal/svc/invitation.go) applies the product's visibility rules. After read admission, hidden and missing objects both return 404.

## Choose a command

| API | What a successful write records | Still to supply |
| --- | --- | --- |
| [Base](cmd/api/) | Invitation and receipt | Account administration, membership policy, retention and any delivery requirement |
| [Jobs](jobs/) | Also a durable mail delivery row and River mail job | [Worker settings](jobs/cmd/worker/worker.yaml), sender domain, Resend API key and product templates |
| [Events](events/) | Also an Outbox obligation and publication job | Relay process, stream and consumer settings, subscriber and its own database |

Choose one [copy recipe](../../docs/development/README.md#take-the-protected-operation). The two extensions each own migration 00003. Combining their effects requires an explicit product decision, grants, SQL history and verification query. When HTTP entry and invitation ownership live in separate services, copy [rpc/](rpc/README.md) with [delegation](../../internal/platform/delegation/README.md). The [browser example](../browser-confirm/) exposes a different action, `POST /v1/confirm`.

## Change and check

Try a new recipient rule in [email.go](internal/svc/email.go) and add both a permitted and rejected address to the [operation test](internal/handler/operation_test.go). Edit [invitations.api](invitations.api) for a wire change. Run `just generate http` from the repository root and `go test -race -count=1 ./examples/invitations/...`. Exercise the [independent build](../../tests/adoption/invitations_adoption_test.go) and [integration tests](integration/) with `just test-integration`. Inspect the saved rows and the next caller's response after restart and revocation.
