# Split Booking across two services

[Booking](../README.md) · [Delegation](../../../internal/platform/delegation/README.md) · [Authorization checks](../../../tests/authorization.md)

Booking reuses the same [`internal/platform/delegation`](../../../internal/platform/delegation/README.md) and [`internal/platform/peer`](../../../internal/platform/peer/) packages as Invitations without copying token exchange, JWT verification or mTLS peer-binding code.

## What stays specific to Booking

- **Different business policy:** Booking maps `(issuer, subject)` to `customers` and `office_staff(office, rooms, manages)` with `FOR UPDATE` locking in [`svc.Reserve`](../internal/svc/reserve.go) and shared visibility in `svc.GetReservation`, rather than team membership. The portal mounts both `POST /v1/reservations` and `GET /v1/reservations/:id` through `BookingService` RPCs without direct database access.
- **Different outcomes:** Booking keeps `codes.AlreadyExists` mapped to `409 conflict` while delegating all shared write and read error rules (including `write-outcome: uncommitted` overload `503` and pre-commit timeout `504` vs `500 outcome_unknown`) to [`delegation.WriteRPCWriteProblem`](../../../internal/platform/delegation/http.go) and [`delegation.WriteRPCReadProblem`](../../../internal/platform/delegation/http.go). It enforces room access to both the requested room and any stored replay room (`403` before `422`), returns `404` on hidden or foreign reads, and checks `ReservationProjection FOR UPDATE OF m` on unary health readiness.

## Add confirmation mail

The owner can pass `bookingrpc.Delivery{AccessSQL: producer.AccessSQL, Enqueue: enqueue}` by pointer to `NewServerWithDelivery`. Use the [Booking producer](../jobs/producer/enqueue.go) to construct `enqueue`. The HTTP and RPC entry points share [one delivery type and grant check](../internal/svc/servicecontext.go). The standalone RPC example uses `NewServer` without email dependencies.

[TestBookingHTTPAndRPCMailDelivery](../integration/mail_test.go) checks the readiness response after permission loss and recovery, rollback on failed enqueue and replay through the other transport. Both directions must leave one reservation, one delivery and one job per operation.

## Verify locally

```sh
buf lint
go test -count=1 -race ./examples/booking/...
go test -count=1 -race -p=1 -tags=integration -run '^TestBooking(Delegation|HTTPAndRPCMailDelivery)$' ./examples/booking/integration
```
