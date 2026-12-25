# Split Booking across two services

[Booking](../README.md) · [Delegation](../../../internal/platform/delegation/README.md) · [Authorization checks](../../../tests/authorization.md)

Reuses [`internal/platform/delegation`](../../../internal/platform/delegation/README.md) and [`internal/platform/peer`](../../../internal/platform/peer/) unchanged (zero copied token exchange, JWT verification, or mTLS peer binding).

* **Owner gRPC server ([`server.go`](server.go)):** `bookingrpc.NewServer` (optional `ServerConfig.Delivery`), independent of `internal/types`, `booking.api`, and the HTTP app.
* **Calling HTTP portal ([`portal.go`](portal/portal.go)):** `portal.Mount` serves `POST /v1/reservations` and `GET /v1/reservations/:id` via `BookingService` RPCs with zero DB access.

## Booking-specific policy and budgets

* **Policy & outcomes:** maps `(issuer, subject)` to `customers` and `office_staff(office, rooms, manages)` with `FOR UPDATE` in [`svc.Reserve`](../internal/svc/reserve.go) and shared visibility in `svc.GetReservation` (not team membership). Maps `codes.AlreadyExists` -> `409 conflict`; delegates shared write/read problems (`write-outcome: uncommitted` `503`, `504`, `500 outcome_unknown`) to [`delegation.WriteRPCWriteProblem`](../../../internal/platform/delegation/http.go) and [`WriteRPCReadProblem`](../../../internal/platform/delegation/http.go). Requires room access to requested and stored replay rooms (`403` before `422`), returns `404` on hidden/foreign reads, and checks trust + `ReservationProjection FOR UPDATE OF m` via `peer.WithReadiness`.
* **Budgets:** owner reserves `550 ms` commit + `50 ms` response (rejects `<= 600 ms`); portal reserves another `50 ms` (rejects `<= 650 ms`). Add headroom for auth, token exchange, network, and SQL. Set the prebuilt RPC client timeout above [owner reserve](../internal/svc/reserve.go) and within remaining portal budget (portal cannot inspect client timeouts; shorter per-request deadlines apply).
* **Confirmation mail:** set `ServerConfig.Delivery: &bookingrpc.Delivery{AccessSQL: producer.AccessSQL, Enqueue: enqueue}` on `NewServer`/`NewHandler` via [`producer`](../jobs/producer/enqueue.go); HTTP and RPC share [`servicecontext.go`](../internal/svc/servicecontext.go). Leave nil to omit mail.

## Copy and regenerate

Follow the [copy and Buf workflow](../../../docs/development/README.md#use-a-pattern-in-a-product) with Go from `go.mod`, `buf`, `protoc-gen-go`, and `protoc-gen-go-grpc` ([shared rules](../../README.md#shared-rules-for-all-examples)):

* **Owner copy:** `LICENSE`, `go.mod`, `go.sum`, `deploy/postgres.sql`; `examples/booking` -> `services/booking` (`internal/svc/`, `migrations/`, `verify.sql`, `rpc/api/`, `rpc/{buf.gen.yaml,server.go,rpc_test.go}`); `internal/platform/{endpoint,idempotency,runtime,postgres,secretfile,tlsroots,peer,delegation,web,identity/bearer}` (`web` is copied because `identity/bearer` and `delegation` co-locate HTTP middleware/problem helpers there). Add `rpc/portal` + `internal/types` to adopt the portal.
* **Codegen & excluded deps:** rename module (`example.org/bookingrpc`), rewrite `*.go`/`*.proto`/`buf.gen.yaml`, run `(cd services/booking/rpc && buf generate api/proto)`, tidy/build/test. Owner excludes `internal/types`, `rpc/portal`, `river`, `nats`, `mail`.

## Verify locally

```sh
buf lint
go test -count=1 -race ./examples/booking/...
go test -count=1 -race -p=1 -tags=integration -run '^TestBooking(Delegation|HTTPAndRPCMailDelivery)$' ./examples/booking/integration
go test -count=1 -race -tags=integration -run '^TestDelegationAdoption$' ./tests/adoption
```

| Test | File | Coverage |
| --- | --- | --- |
| `TestBookingDelegation` | [delegation_test.go](../integration/delegation_test.go) | Portal-to-owner delegated RPC writes, reads, auth, error mapping. |
| `TestBookingHTTPAndRPCMailDelivery` | [mail_test.go](../integration/mail_test.go) | Grant loss/recovery readiness, enqueue-failure rollback, cross-transport replay (1 reservation, 1 delivery, 1 job). |
| `TestDelegationAdoption` | [delegation_adoption_test.go](../../../tests/adoption/delegation_adoption_test.go) | Independent module build/tests of copied delegated RPC service. |
