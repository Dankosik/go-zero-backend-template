# Split Invitations across two services

[Invitations](../README.md) · [Delegation](../../../internal/platform/delegation/README.md) · [Authorization checks](../../../tests/authorization.md)

Use this package only when HTTP entry and invitation ownership live in separate services; in a monolith call [`svc.Invitations`](../internal/svc/postgres.go) directly without RPC or token exchange. Shared token-exchange, RFC 9068 validation (`typ="at+jwt"`, single `aud`, `azp == client_id`, non-empty `sid`), header-isolation, and `write-outcome: uncommitted` rules live in [delegation](../../../internal/platform/delegation/README.md).

## Service boundaries

- **Portal ([`portal.go`](portal.go)):** authenticates with `identity.Bearer`, enforces token scopes before parsing key/body/ID, validates HTTP syntax locally (no pre-parse RPC), reserves time via `rpcclient.WithReserve`, exchanges tokens for `audience="invitations-rpc"` (narrowing reads to `invitations.get`), and calls `InvitationsService.CreateInvitation` (`POST /v1/invitations`) or `InvitationsService.GetInvitation` (`GET /v1/invitations/:id`) over `rpcclient.ConnectTLS` (`grpc.PerRPCCredentials`, `grpc.Trailer`). Maps errors with [`delegation.WriteRPCWriteProblem`](../../../internal/platform/delegation/http.go) / [`WriteRPCReadProblem`](../../../internal/platform/delegation/http.go); never queries Invitations tables or forwards raw `Authorization`, `Cookie`, or `Idempotency-Key`.
- **Owner ([`server.go`](server.go)):** rejects `TimeoutMillis <= svc.WriteReserve` at startup, binds mTLS client DNS SANs to Keycloak `ClientID`s via `delegation.NewServer` + `peer.WithReadiness`, checks `ServiceOnly`/`RequiresUser` grants and current account/membership rights before field validation or receipts, marks confirmed pre-commit aborts with `delegation.MarkUncommitted` ([PostgreSQL boundaries](../../../internal/platform/postgres/README.md#further-boundaries) → portal `503 dependency_unavailable` / `504 timeout`, unknown commit/lost reply stays pending for original key+payload retry), and delegates writes, reads, and replay (`AuthorizeReplay` before `saved.Match`) to [`svc.Invitations`](../internal/svc/postgres.go).
- **Mail lookup (`ServiceOnly` mTLS, [`mailserver/`](mailserver/server.go)):** serves `InvitationsMailService.GetInvitationMailData` ([`invitations_mail.proto`](api/proto/invitations/mail/v1/invitations_mail.proto)) to [event mail](../events/mail/README.md) via `peer.NewTLSServer` + `peer.WithReadiness(inv.Ready)` (no user JWT/Keycloak); rejects unlisted peers/methods and `authorization`/unexpected metadata, omits `recipient_email` when revoked, and reads `svc.Invitations.MailSource`.
- **Background workers:** River dispatch, Outbox relay, and `ServiceOnly` mail lookup stay independent of live user sessions and delegation tokens.

Verified by [server_test.go](server_test.go) (owner status/trailer) and [rpc_test.go](rpc_test.go) (portal responses with/without proof).

## Verify locally

```sh
buf lint
go test -count=1 -race ./examples/invitations/...
go test -count=1 -race -p=1 -tags=integration -run '^TestInvitationsDelegation$' ./examples/invitations/integration
```
