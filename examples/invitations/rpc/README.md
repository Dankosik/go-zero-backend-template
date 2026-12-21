# Split Invitations across two services

[Invitations](../README.md) · [Delegation](../../../internal/platform/delegation/README.md) · [Authorization checks](../../../tests/authorization.md)

Use this package only when the product places HTTP entry and invitation ownership in separate services. Inside a monolith call [`svc.Invitations`](../internal/svc/postgres.go) directly without RPC or token exchange.

## What each side owns

1. **Calling service ([`portal.go`](portal.go)):** authenticates the end user with `identity.Bearer`, validates the operation key and JSON payload, reserves response time with `peer.WithReserve`, exchanges the verified subject token via `delegation.Exchanger` for `audience="invitations-rpc"`, and calls `InvitationsService.CreateInvitation` over `peer.ConnectTLS` with per-call `grpc.PerRPCCredentials`. Never copies raw HTTP `Authorization`, `Cookie` or `Idempotency-Key` headers into gRPC metadata.
2. **Owner service ([`server.go`](server.go)):** binds allowed mTLS client DNS SANs to expected Keycloak `ClientID`s via `delegation.NewServer`, checks `ServiceOnly` vs `RequiresUser` method grants, validates `typ="at+jwt"`, single `aud`, `azp == client_id`, non-empty `sid` and timestamps, and delegates account mapping, membership locks (`FOR SHARE`), domain rules and replay checks (`AuthorizeReplay` before `saved.Match`) to the unchanged [`svc.Invitations`](../internal/svc/postgres.go).
3. **Background workers:** local River dispatch and Outbox relay remain independent of live user sessions and delegation tokens.

## Verify locally

```sh
buf lint
go test -count=1 -race ./examples/invitations/...
go test -count=1 -race -p=1 -tags=integration -run '^TestInvitationsDelegation$' ./examples/invitations/integration
```
