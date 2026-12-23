# Split Booking across two services

[Booking](../README.md) · [Delegation](../../../internal/platform/delegation/README.md) · [Authorization checks](../../../tests/authorization.md)

Booking reuses the same [`internal/platform/delegation`](../../../internal/platform/delegation/README.md) and [`internal/platform/peer`](../../../internal/platform/peer/) packages as Invitations without copying token exchange, JWT verification or mTLS peer-binding code.

The owner gRPC server lives in [`examples/booking/rpc`](server.go) (`bookingrpc.NewServer`, with optional `ServerConfig.Delivery`). The calling HTTP portal lives in its own subpackage [`examples/booking/rpc/portal`](portal/portal.go) (`portal.Mount`), so an RPC-only owner service does not need `examples/booking/internal/types`, `booking.api` or the HTTP Booking application.

## What stays specific to Booking

- **Different business policy:** Booking maps `(issuer, subject)` to `customers` and `office_staff(office, rooms, manages)` with `FOR UPDATE` locking in [`svc.Reserve`](../internal/svc/reserve.go) and shared visibility in `svc.GetReservation`, rather than team membership. The [portal](portal/portal.go) mounts both `POST /v1/reservations` and `GET /v1/reservations/:id` through `BookingService` RPCs without direct database access.
- **Different outcomes:** Booking keeps `codes.AlreadyExists` mapped to `409 conflict` while delegating all shared write and read error rules (including `write-outcome: uncommitted` overload `503` and pre-commit timeout `504` vs `500 outcome_unknown`) to [`delegation.WriteRPCWriteProblem`](../../../internal/platform/delegation/http.go) and [`delegation.WriteRPCReadProblem`](../../../internal/platform/delegation/http.go). It enforces room access to both the requested room and any stored replay room (`403` before `422`), returns `404` on hidden or foreign reads, and checks trust and `ReservationProjection FOR UPDATE OF m` through `peer.WithReadiness`.

## Write deadlines

The Booking owner reserves 550 ms for commit and 50 ms for its response. The portal reserves another 50 ms for its own response. The owner rejects a server timeout of 600 ms or less and the portal rejects 650 ms or less. Allow additional time for authentication, token exchange, the network and SQL.

When constructing the RPC client, set the target timeout above the [owner's write reserve](../internal/svc/reserve.go) and within the remaining portal budget. The portal receives a prebuilt client and cannot inspect its timeout. A caller can still supply a shorter deadline on an individual request.

## Copy and regenerate

Start at the repository root with Go from `go.mod`, `buf`, `protoc-gen-go` and `protoc-gen-go-grpc` on PATH. The following copies only the owner gRPC server without the Booking HTTP application or mail packages. To also adopt the calling HTTP portal, copy `examples/booking/rpc/portal` and `examples/booking/internal/types`.

```sh
set -e
export GOENV=off GOWORK=off GOTOOLCHAIN=local
product=$(mktemp -d)
platform=internal/platform
app=services/booking
mkdir -p "$product/$platform/identity" "$product/$app/internal" "$product/$app/rpc" "$product/deploy"
cp LICENSE go.mod go.sum "$product/"
cp deploy/postgres.sql "$product/deploy/"
for package in endpoint idempotency runtime postgres secretfile tlsroots peer delegation web; do
  cp -R "$platform/$package" "$product/$platform/"
done
cp -R "$platform/identity/bearer" "$product/$platform/identity/"
cp -R examples/booking/internal/svc "$product/$app/internal/"
cp -R examples/booking/migrations "$product/$app/"
cp examples/booking/verify.sql "$product/$app/"
cp -R examples/booking/rpc/api "$product/$app/rpc/"
cp examples/booking/rpc/buf.gen.yaml examples/booking/rpc/server.go examples/booking/rpc/rpc_test.go "$product/$app/rpc/"
cd "$product"
go mod edit -module=example.org/bookingrpc
find services internal \( -name '*.go' -o -name '*.proto' -o -name 'buf.gen.yaml' \) -exec perl -pi -e \
  's!example\.com/backend/examples/booking!example.org/bookingrpc/services/booking!g; s!example\.com/backend/!example.org/bookingrpc/!g' {} +
(cd "$app/rpc" && buf generate api/proto)
go mod tidy
go mod verify
go build -mod=readonly ./...
go test -mod=readonly -race -count=1 ./...
```

`internal/platform/web` is still copied because `identity/bearer` and `delegation` currently co-locate their HTTP middleware and problem helpers in those packages. The owner gRPC server itself has no dependency on `examples/booking/internal/types`, `examples/booking/rpc/portal`, `river`, `nats` or `mail`.

## Add confirmation mail

The owner can set `ServerConfig.Delivery` to `&bookingrpc.Delivery{AccessSQL: producer.AccessSQL, Enqueue: enqueue}` when calling `NewServer` (or pass it to `NewHandler`). Use the [Booking producer](../jobs/producer/enqueue.go) to construct `enqueue`. The HTTP and RPC entry points share [one delivery type and grant check](../internal/svc/servicecontext.go). Leave `Delivery` nil for the standalone RPC example without email dependencies.

[TestBookingHTTPAndRPCMailDelivery](../integration/mail_test.go) checks the readiness response after permission loss and recovery, rollback on failed enqueue and replay through the other transport. Both directions must leave one reservation, one delivery and one job per operation.

## Verify locally

```sh
buf lint
go test -count=1 -race ./examples/booking/...
go test -count=1 -race -p=1 -tags=integration -run '^TestBooking(Delegation|HTTPAndRPCMailDelivery)$' ./examples/booking/integration
go test -count=1 -race -tags=integration -run '^TestDelegationAdoption$' ./tests/adoption
```
