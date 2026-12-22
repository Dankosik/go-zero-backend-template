# Adopt sign-in and room reservations in Booking

Booking allows self-registration. Only a verified login may create a customer.
PostgreSQL enforces one UUID per exact issuer and subject. After an insert or a
conflict, the next statement reads the committed UUID. A later request or a
Bearer token for an unknown customer cannot register anyone.

[booking.NewAPI](booking.go) mounts the [routes](booking.api) on a go-zero
server that requires a Bearer token for `booking-api` from client `booking-web`
with scope `booking.read`. [site.New](site/server.go) mounts the same routes on
a separate server with browser sessions. Keep the client secret and session
keys on that server.

## Reserve a room

The office owner enrolls an employee by adding an `office_staff` row.
Room lists may be empty. Neither list accepts a NULL element. Each customer has one fixed office for the lifetime of their reservations.
Deleting the staff row ends access. The example models one slot per room
in each office. Room names are exact strings local to that office.

* On the Bearer API, send `POST /v1/reservations` with the additional
  `booking.write` scope, a single quoted UUID in `Idempotency-Key` and
  `application/json` body `{"room":"R1"}`. Any employee listed for R1 in
  `rooms` can reserve it. Expect `201`, an `id` and a relative `Location`.
  A new request for an occupied slot returns `409 conflict`.
* On either server, `GET /v1/reservations/:id` returns the ID and room to
  the owner with room access or a colleague who manages that room in
  `manages`. A hidden or absent reservation returns `404`. The count at
  `GET /v1/reservations/count` includes only the caller's own visible reservations.
  Managing a room lets a colleague read its bookings without adding them to their count.

[The write](internal/handler/reservations.go) checks the employee before
reading the key or body. Under Read Committed it locks that employee's row
for update, serializing their writes with one another and with revocation.
The immutable reservation itself records the key, original room and ID.
After a lost reply or `500 outcome_unknown`, retry with the same account,
room and key while history is intact. Access to both requested and original
rooms is required. Loss of either returns `403` before an authorized mismatch
could return `422`. An allowed repeat returns the same `201` and `Location`
without trying to occupy the slot again. If history is lost, stop retries
and reconcile reservations and permissions before reopening writes.

Both servers check the read projection for readiness. The API checks the
privilege to lock staff membership. It can recover an existing booking
without INSERT. Verify the INSERT grant separately before enabling new
reservations. When HTTP entry and reservation ownership live in separate
services, see [Booking RPC](rpc/README.md).

For confirmation emails, pass the same [delivery settings](internal/svc/servicecontext.go)
to `NewAPIWithDelivery` and `bookingrpc.NewServerWithDelivery` when both serve
the same database. [Reserve](internal/svc/reserve.go) queues mail only for a new
booking, in its transaction. A retry through either transport recovers the
original reservation. See the [mail worker](jobs/README.md) and the
[cross-transport check](integration/mail_test.go).

## Copy the example

Start at the repository root with the Go toolchain from `go.mod` and goctl 1.11.0 on PATH. This copies
the Bearer API, the browser site and the database-free tests into a new module.
The product supplies the command, pool, issuer trust and listener settings.
For a Bearer-only product omit `site`, `identity/browser` and the session SQL.
Supply an enrollment process for new customers in that case.

```sh
export GOENV=off GOWORK=off GOTOOLCHAIN=local
product=$(mktemp -d)
platform=internal/platform
app=services/booking
src=examples/booking
mkdir -p "$product/$app/internal/handler" "$product/$app/internal/types"
cp LICENSE go.mod go.sum "$product/"
cp -R "$src"/*.go "$src/booking.api" "$src/site" "$src/migrations" "$product/$app/"
cp -R "$src/internal/svc" "$product/$app/internal/"
cp "$src/internal/handler/counthandler.go" "$src/internal/handler/reservations.go" "$product/$app/internal/handler/"
for package in endpoint idempotency runtime runtime/correlation postgres web identity/bearer identity/browser
do
  mkdir -p "$product/$platform/$package"
  find "$platform/$package" -maxdepth 1 -name '*.go' ! -name '*_test.go' -exec cp {} "$product/$platform/$package/" \;
done
cp "$platform/identity/browser/"*.sql "$product/$platform/identity/browser/"
cd "$product"
go mod edit -module=example.org/booking
find services internal -name '*.go' -exec perl -pi -e \
  's!example\.com/backend/examples/booking!example.org/booking/services/booking!g; s!example\.com/backend/!example.org/booking/!g' {} +
stage=$(mktemp -d)
cp go.mod "$app/booking.api" "$stage/"
(
  cd "$stage"
  mkdir -p "$app"
  go work init .
  HOME="$PWD" TMPDIR="$PWD" GOWORK="$PWD/go.work" goctl api go --api booking.api --dir "$app"
)
cp "$stage/$app/internal/handler/routes.go" "$app/internal/handler/"
cp "$stage/$app/internal/types/types.go" "$app/internal/types/"
go mod tidy
go build -mod=readonly ./...
go vet -mod=readonly ./...
go test -mod=readonly -race -count=1 ./...
go list -deps ./services/booking
```

Check that the API dependency list excludes `identity/browser`, `oauth2` and
the template's test fixtures. Keep the resulting module files. Regenerate
from `booking.api` in a temporary workspace with goctl when changing the
contract. Copy back only `internal/handler/routes.go` and `internal/types/types.go`.

## Verify in the template

From the repository root run the following. The integration suite needs a
local Docker socket for disposable PostgreSQL and starts its own TLS issuer.
Keep [integration](integration/) and the test fixtures outside product code.

```sh
just generate http
go test -count=1 -race ./examples/booking/...
go test -count=1 -race -tags=integration ./examples/booking/integration
```

Check that `TestBooking` passed. It holds a table lock until both callbacks
are waiting to insert the same customer. After release both sessions must
report the same UUID. The test checks the customer's count against another
customer's reservations, rejects a token for `invitations-api`, advances the
provider clock through refresh, logs out, retries the old cookie and signs
in again. The test uses a local TLS issuer and mounted handlers. Browser and
Keycloak deployment checks are separate.

Check the room list constraints and office and customer isolation in [TestBookingAuthorization](integration/authorization_test.go).
`Employee` checks office isolation, scope and occupied slots. `Manager`
withdraws read access while preserving the owner's access. `Replay`
revokes R1 while leaving R2 available, then restores R1 and renews the
token. The same key still recovers one reservation with INSERT revoked.
The tests inspect committed rows from a separate pool. `TestBookingContention` uses an application pool with a Repeatable Read default and verifies that the write selects Read Committed. It waits for real lock contention before commit, revocation and cancellation. `TestBookingReadiness` verifies loss and recovery of the required grants.

## Provision the database

Apply the [booking migration](migrations/00001_booking.sql) through the
product's migration process. For browser sign-in include the platform's
[session](../../internal/platform/identity/browser/schema.sql) and
[attempt](../../internal/platform/identity/browser/attempts.sql) tables.
Set the application's search path to its private schema. Both roles need SELECT on customers,
office_staff and reservations. Grant the browser role access to session
and attempt storage and INSERT on customers. Grant the API role INSERT on
reservations and UPDATE only on the generated `office_staff.lock_anchor`
column for row locking. Only the office owner changes room permissions.
Use your own registered origin, client, audience, scopes and key material.
Drain the servers before closing trust and the pool.
