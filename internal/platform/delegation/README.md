# Delegated RPC authentication

[Capability catalog](../README.md) · [Identity](../identity/README.md) · [Service clients](../../../docs/architecture/service-clients/README.md) · [Authorization checks](../../../tests/authorization.md)

**Promise.** RFC 8693 user token exchange and mTLS peer-to-client gRPC guard for downstream unary RPCs acting for an authenticated user. Keep monolith calls in process and non-user RPCs on `ServiceOnly` mTLS without importing this package.

## Caller

* Verify user tokens via [`identity.Bearer`](../identity/bearer/bearer.go) (confines subject token to request context).
* Construct [`delegation.NewExchanger`](exchanger.go) once: [`identity.Trust`](../identity/bearer/trust.go), confidential client credentials, timeout/size limits, explicit targets.
* Reserve budget via [`rpcclient.WithReserve`](../peer/rpcclient/client.go), call `exchanger.Exchange(stageCtx, target, scopes...)`, attach [`Credentials`](exchanger.go) (`grpc.PerRPCCredentials(creds)`, `grpc.Trailer(&trailer)`) over `rpcclient.ConnectTLS`, and map failures with [`WriteExchangeProblem`](http.go), [`WriteRPCWriteProblem`](http.go), or [`WriteRPCReadProblem`](http.go). Never forward raw `Authorization`, cookies, or `Idempotency-Key`.
* `Exchange` intersects requested scopes with the verified user token pre-Keycloak, requires nonempty `sid`, enforces `RequireTransportSecurity() == true`, verifies the returned JWT locally, and redacts credentials from formatting/marshaling.

### Write trailers

[Peer server](../peer/server.go) bounds request reads before admission; busy/draining servers reject pre-handler with trailer `write-outcome: uncommitted` (owners also set it via [`MarkUncommitted`](http.go) after confirmed DB abort).

* `Unavailable` / `ResourceExhausted` + trailer → `503 dependency_unavailable`; `DeadlineExceeded` + trailer → `504 timeout`.
* Same statuses without trailer → `500 outcome_unknown` (recover with original key/payload).
* Client `budget_exhausted` → pre-dispatch timeout while caller stayed live (no trailer).

## Receiver

* Construct [`delegation.NewServer`](server.go) once with receiver `Audience` (Keycloak client ID). Per allowed mTLS DNS SAN, grant canonical methods (`ServiceOnly` / `RequiresUser`, [`peer.ValidFullMethod`](../peer/server.go)); set unique `ClientID` (`azp` + `client_id`) if any `RequiresUser` grant exists, omit for `ServiceOnly`-only peers.
* Pass `guard.AllowedPeers()`, `peer.WithUnaryInterceptors(guard.UnaryServerInterceptor())`, and [`peer.WithReadiness`](../peer/server.go) to [`peer.NewTLSServer`](../peer/server.go); start with `server.Serve(startup)`.
* In `RequiresUser` handlers, read [`delegation.Caller(ctx)`](server.go), map `(Access.Issuer, Access.Subject)` to local account + current PostgreSQL permissions, and recheck access before returning saved idempotency decisions/conflicts.

## Keycloak 26.8.3

* **Calling confidential clients:** `standard.token.exchange.enabled=true` (Standard Token Exchange V2), `fullScopeAllowed=false`, `serviceAccountsEnabled=false`, `access.token.header.type.rfc9068=true`, short `access.token.lifespan`, `oidc-hardcoded-claim-mapper` for `client_id`.
* **Receivers:** register as realm clients; grant via client scope using `included.client.audience` with `include.in.token.scope=false` (V2 rejects non-client audiences).
* Verify realm policies, mTLS certs, key rotation, and network isolation per environment.
