# Adopt sign-in and room reservations in Booking

Booking allows self-registration. Only a verified login may create a customer.
PostgreSQL enforces one UUID per exact issuer and subject. After an insert or a
conflict, the next statement reads the committed UUID. A later request or a
Bearer token for an unknown customer cannot register anyone.

[booking.go](booking.go) mounts the [routes](booking.api) on two separate
go-zero servers. The site uses a browser session. The API requires a Bearer
token for `booking-api` from client `booking-web` with scope `booking.read`.
Keep the client secret and session keys on the server that handles browser sessions.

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

Use `go test -count=1 -race -tags messaging ./tests/adoption/testdata/booking` at the repository root with a local Docker socket. This starts disposable PostgreSQL through the repository fixture. Both servers check the read projection for readiness. The API also checks the privilege needed to lock staff membership. It can recover an existing booking without INSERT. Verify the INSERT grant separately before enabling new reservations.

## Copy the example

Start at the repository root with the Go toolchain from `go.mod`. Use a new
directory outside the checkout. The four-level product path below preserves
the test's relative paths to the shared SQL. Adjust those paths if you choose
a different layout.

```sh
export GOENV=off GOWORK=off GOTOOLCHAIN=local GOFLAGS=''
tools=$(mktemp -d)
GOBIN="$tools" go -C dev/tools install -mod=readonly github.com/zeromicro/go-zero/tools/goctl
export PATH="$tools:$PATH"
product=$(mktemp -d)
platform=internal/platform
app=services/reservations/internal/booking
src=tests/adoption/testdata/booking
mkdir -p "$product/$app/internal/handler" "$product/$platform"
cp LICENSE go.mod go.sum "$product/"
cp "$src/booking.go" "$src/booking_test.go" "$src/booking_unit_test.go" "$src/database_test.go" "$src/authorization_test.go" \
  "$src/booking.api" "$src/schema.sql" "$product/$app/"
cp "$src/internal/handler/counthandler.go" "$src/internal/handler/reservations.go" "$product/$app/internal/handler/"
cp -R "$src/internal/svc" "$product/$app/internal/"
for package in endpoint idempotency local postgres web
do
  mkdir "$product/$platform/$package"
  cp "$platform/$package"/*.go "$product/$platform/$package/"
done
cp -R "$platform/identity" "$product/$platform/"
cd "$product"
go mod edit -module=example.org/booking
find services internal -name '*.go' -exec perl -pi -e \
  's!example\.com/backend/tests/adoption/testdata/booking!example.org/booking/services/reservations/internal/booking!g; s!example\.com/backend/!example.org/booking/!g' {} +
```

Generate the routes and types from [booking.api](booking.api).
Keep the product's handlers, server construction and tests. Run this block in
the product again after changing the contract. To regenerate in the template,
set `app=tests/adoption/testdata/booking` and run the same block from its root.

```sh
stage=$(mktemp -d)
cp go.mod "$app/booking.api" "$stage/"
(
  cd "$stage"
  mkdir -p "$app"
  go work init .
  HOME="$PWD" TMPDIR="$PWD" GOWORK="$PWD/go.work" goctl api go --api booking.api --dir "$app"
)
mkdir -p "$app/internal/types"
cp "$stage/$app/internal/handler/routes.go" "$app/internal/handler/"
cp "$stage/$app/internal/types/types.go" "$app/internal/types/"
```

In the new module, prune the copied dependency pins.

```sh
go mod tidy
```

Keep the resulting module files. From this point the product needs only its
own sources, Go dependencies and the test database. Inspect `go.mod` for local
replacements, `go list -deps -test ./...` for unexpected imports and
`go list -deps ./internal/platform/identity` to confirm that the Bearer-only
package stays independent of `oauth2` and `pgx`.

## Exercise the copied product

Plain tests run without PostgreSQL. For the `auth` suite, set
`P15_DATABASE_URL` privately to a disposable PostgreSQL 18 database with
permission to create schemas, at least three pool connections and the default
read committed isolation level. The authorization and session tests need
permission to create, assume and drop temporary roles. Keep those permissions
exclusive to the test setup. Each test creates and drops its own schema.
The `auth` tests require this variable. Omit the repository-only `cluster_test.go` from the copy.

```sh
go build -mod=readonly ./...
go vet -mod=readonly ./...
go vet -mod=readonly -tags auth ./...
go test -mod=readonly -race -count=1 -v ./...
go test -mod=readonly -tags auth -race -count=1 -v ./...
```

Check that `TestBooking` passed. It holds a table lock until both callbacks
are waiting to insert the same customer. After release both sessions must
report the same UUID. The test checks the customer's count against another
customer's reservations, rejects a token for `invitations-api`, advances the
provider clock through refresh, logs out, retries the old cookie and signs
in again. The test uses a local TLS issuer and mounted handlers. Browser and
Keycloak deployment checks are separate.

Check the room list constraints and office and customer isolation in [TestBookingAuthorization](authorization_test.go).
`Employee` checks office isolation, scope and occupied slots. `Manager`
withdraws read access while preserving the owner's access. `Replay`
revokes R1 while leaving R2 available, then restores R1 and renews the
token. The same key still recovers one reservation with INSERT revoked.
The tests inspect committed rows from a separate pool. `TestBookingContention` uses an application pool with a Repeatable Read default and verifies that the write selects Read Committed. It waits for real lock contention before commit, revocation and cancellation. `TestBookingReadiness` verifies loss and recovery of the required grants.

For a real product, apply `internal/platform/identity/browser/schema.sql`,
`internal/platform/identity/browser/attempts.sql` and the product's
[`schema.sql`](schema.sql) through its migration process. Set the application's
search path to its private schema. Both roles need SELECT on customers,
office_staff and reservations. Grant the browser role access to session
and attempt storage and INSERT on customers. Grant the API role INSERT on
reservations and UPDATE only on the generated `office_staff.lock_anchor`
column for row locking. Only the office owner changes room permissions.
Use your own registered origin, client, audience, scopes and key material.
Drain the servers before closing trust and the pool.
