# Split Invitations across two services

[Invitations](../README.md) · [Delegation](../../../internal/platform/delegation/README.md) · [Authorization checks](../../../tests/authorization.md)

Use this package only when the product places HTTP entry and invitation ownership in separate services. Inside a monolith call [`svc.Invitations`](../internal/svc/postgres.go) directly without RPC or token exchange.

## What each side owns

1. **Calling service ([`portal.go`](portal.go)):** authenticates the end user with `identity.Bearer`, enforces token action scopes before parsing the key, body or ID, validates HTTP envelope syntax locally (avoiding a separate pre-parse RPC round-trip), reserves response time with `rpcclient.WithReserve`, exchanges the verified subject token via `delegation.Exchanger` for `audience="invitations-rpc"` (narrowing reads to `invitations.get`), and calls `InvitationsService.CreateInvitation` (`POST /v1/invitations`) or `InvitationsService.GetInvitation` (`GET /v1/invitations/:id`) over `rpcclient.ConnectTLS` with `grpc.PerRPCCredentials` and `grpc.Trailer`. Shared write and read error mapping uses [`delegation.WriteRPCWriteProblem`](../../../internal/platform/delegation/http.go) and [`delegation.WriteRPCReadProblem`](../../../internal/platform/delegation/http.go). Never copies raw HTTP `Authorization`, `Cookie` or `Idempotency-Key` headers into gRPC metadata and never accesses Invitations tables directly.
2. **Owner service ([`server.go`](server.go)):** rejects `TimeoutMillis <= svc.WriteReserve` at startup (matching the HTTP server), binds allowed mTLS client DNS SANs to expected Keycloak `ClientID`s via `delegation.NewServer`, wires trust and database readiness via `peer.WithReadiness`, checks `ServiceOnly` vs `RequiresUser` method grants, validates `typ="at+jwt"`, single `aud`, `azp == client_id`, non-empty `sid` and timestamps, checks current account and membership rights before validating request fields or consulting receipts, marks confirmed pre-commit timeouts and unavailability with `delegation.MarkUncommitted`, and delegates writes, reads, domain rules and replay checks (`AuthorizeReplay` before `saved.Match`) to the unchanged [`svc.Invitations`](../internal/svc/postgres.go).
3. **Mail lookup (`ServiceOnly` mTLS, [`mailserver/`](mailserver/server.go)):** exposes `InvitationsMailService.GetInvitationMailData` ([`invitations_mail.proto`](api/proto/invitations/mail/v1/invitations_mail.proto)) to the event-driven [mail worker](../events/mail/README.md) over `peer.NewTLSServer` with `peer.WithReadiness(inv.Ready)` without user JWTs or Keycloak. Rejects unlisted mTLS peers, unlisted methods and any `authorization` or unexpected metadata, omits `recipient_email` when the invitation is revoked, and delegates reads to `svc.Invitations.MailSource`.
4. **Background workers:** local River dispatch, Outbox relay and `ServiceOnly` mail lookup remain independent of live user sessions and delegation tokens.

## Recover a failed write

The [owner](server.go) marks a [confirmed commit abort](../../../internal/platform/postgres/README.md#further-boundaries) as uncommitted. With that trailer, the portal returns `503 dependency_unavailable` or `504 timeout` if the deadline expired before commit. An unknown commit or a lost reply leaves the result pending. Retry only with the original key and payload. The [mapping tests](server_test.go) cover the owner's status and trailer, and the [portal tests](rpc_test.go) check the HTTP response with and without proof.

## Verify locally

```sh
buf lint
go test -count=1 -race ./examples/invitations/...
go test -count=1 -race -p=1 -tags=integration -run '^TestInvitationsDelegation$' ./examples/invitations/integration
```
