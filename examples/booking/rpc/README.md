# Split Booking across two services

[Booking](../README.md) · [Delegation](../../../internal/platform/delegation/README.md) · [Authorization checks](../../../tests/authorization.md)

Booking reuses the same [`internal/platform/delegation`](../../../internal/platform/delegation/README.md) and [`internal/platform/peer`](../../../internal/platform/peer/) packages as Invitations without copying token exchange, JWT verification or mTLS peer-binding code.

## What stays specific to Booking

- **Different business policy:** Booking maps `(issuer, subject)` to `customers` and `office_staff(office, rooms, manages)` with `FOR UPDATE` locking in [`svc.Reserve`](../internal/svc/reserve.go), rather than team membership.
- **Different outcomes:** Booking maps an occupied slot to gRPC `AlreadyExists` (`409 conflict`), enforces room access to both the requested room and any stored replay room (`403` before `422`), and checks `ReservationProjection FOR UPDATE OF m` on unary health readiness.

## Verify locally

```sh
buf lint
go test -count=1 -race ./examples/booking/...
go test -count=1 -race -p=1 -tags=integration -run '^TestBookingDelegation$' ./examples/booking/integration
```
