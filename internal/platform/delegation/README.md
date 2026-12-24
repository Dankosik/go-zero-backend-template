# Delegated RPC authentication

[Capability catalog](../README.md) · [Identity](../identity/README.md) · [Service clients](../../../docs/architecture/service-clients/README.md) · [Authorization checks](../../../tests/authorization.md)

Use `delegation` only when a downstream unary RPC service must act on behalf of an authenticated end user. Keep direct monolith calls in process and keep non-user lookups on `ServiceOnly` mTLS without importing this package.

## Caller side

1. Verify the incoming user token with [`identity.Bearer`](../identity/bearer/bearer.go) so the verified subject token stays confined to the request context.
2. Construct [`delegation.NewExchanger`](exchanger.go) once with the process [`identity.Trust`](../identity/bearer/trust.go), confidential client credentials, bounded timeout and size limit, and explicit named targets.
3. Reserve response time with [`rpcclient.WithReserve`](../peer/rpcclient/client.go), call `exchanger.Exchange(stageCtx, target, scopes...)`, attach the returned [`Credentials`](exchanger.go) per RPC via `grpc.PerRPCCredentials(creds)` and `grpc.Trailer(&trailer)` over `rpcclient.ConnectTLS`, and map errors with [`WriteExchangeProblem`](http.go), [`WriteRPCWriteProblem`](http.go) or [`WriteRPCReadProblem`](http.go). Never forward raw HTTP `Authorization`, cookies or `Idempotency-Key` headers.

`Exchanger.Exchange` intersects requested scopes against the verified incoming user token before contacting Keycloak, requires a nonempty subject `sid`, enforces `RequireTransportSecurity() == true`, verifies the returned JWT locally, and redacts raw credentials from formatting and marshaling.

The [peer server](../peer/server.go) bounds the request read before the unary interceptor checks admission. A busy or draining server rejects a complete request before the handler and sends `write-outcome: uncommitted`. The owner can also set this trailer with [`MarkUncommitted`](http.go) after a confirmed database abort.

For writes, the portal maps `Unavailable` and `ResourceExhausted` with that trailer to `503 dependency_unavailable`, and `DeadlineExceeded` with it to `504 timeout`. Without the trailer these statuses yield `500 outcome_unknown`. Recover with the original operation key and payload. The client's `budget_exhausted` diagnostic means the stage ran out of time before dispatch while the caller was still live. It supplies no server trailer.

## Receiver side

1. Construct [`delegation.NewServer`](server.go) once with the receiver’s `Audience` (its registered Keycloak client ID). For each allowed mTLS DNS SAN, grant canonical gRPC methods as `ServiceOnly` or `RequiresUser` using [`peer.ValidFullMethod`](../peer/server.go). Set a unique expected Keycloak `ClientID` (`azp` and `client_id`) for peers with at least one `RequiresUser` grant. Omit `ClientID` for a peer with only `ServiceOnly` grants.
2. Pass `guard.AllowedPeers()` and `peer.WithUnaryInterceptors(guard.UnaryServerInterceptor())` to [`peer.NewTLSServer`](../peer/server.go) (with [`peer.WithReadiness`](../peer/server.go) for service-owned dependency checks), and start with `server.Serve(startup)`.
3. In `RequiresUser` handlers, read [`delegation.Caller(ctx)`](server.go), map `(Access.Issuer, Access.Subject)` to the service's own account and current resource permissions in PostgreSQL, and recheck access before returning any saved idempotency decision or conflict.

## Provider settings (Keycloak 26.8.3)

- Enable Standard Token Exchange V2 (`standard.token.exchange.enabled=true`) only on confidential calling clients. Set `fullScopeAllowed=false`, `serviceAccountsEnabled=false`, `access.token.header.type.rfc9068=true`, a short `access.token.lifespan` and an `oidc-hardcoded-claim-mapper` for `client_id`.
- Register each receiving service as a client in the realm and grant access through a client scope using `included.client.audience` with `include.in.token.scope=false` (custom non-client audiences are rejected by Keycloak V2).
- Verify actual realm policies, mTLS certificates, key rotation and network isolation separately in the product environment.
