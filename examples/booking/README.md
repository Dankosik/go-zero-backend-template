# Adopt sign-in and room reservations in Booking

Booking allows self-registration. Only a verified login may create a customer.
PostgreSQL enforces one UUID per exact issuer and subject. After an insert or a
conflict, the next statement reads the committed UUID. A later request or a
Bearer token for an unknown customer cannot register anyone.

[booking.NewProtectedAPI](booking.go) mounts the [routes](booking.api) on a
TLS 1.3 go-zero server (`web.NewProtected`) that requires a Bearer
token for `booking-api` from client `booking-web` with scope `booking.read`,
including on `404` and `405` responses. [cmd/api](cmd/api/main.go) runs this
server from [booking.yaml](cmd/api/booking.yaml) via [internal/app](internal/app/server.go).
[booking.NewAPI](booking.go) provides a loopback-only HTTP server for local
checks alongside [site.New](site/server.go), which exposes browser sign-in,
session management and the read-only reservation routes (`GET /v1/reservations/count`
and `GET /v1/reservations/:id`). Reservation creation (`POST /v1/reservations`)
is served only by the Bearer API and is not mounted on the browser server. Keep
the client secret and session keys on the browser server.

The local and protected Bearer APIs and the [Booking RPC server](rpc/server.go)
reject `TimeoutMillis` values of 600 or less at startup.
[Reservation writes](internal/svc/reserve.go) need time for database work
in addition to 550 ms for commit and 50 ms for the caller. The
[example configuration](cmd/api/booking.yaml) uses 2000 ms. A shorter client
deadline still takes precedence. The browser server only reads reservations
and does not require this write budget.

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
to `NewProtectedAPIWithDelivery`, `NewAPIWithDelivery` and
`bookingrpc.NewServerWithDelivery` when both serve the same database.
[Reserve](internal/svc/reserve.go) queues mail only for a new booking, in its
transaction. A retry through either transport recovers the original reservation.
See the [mail extension](jobs/README.md) and the
[cross-transport check](integration/mail_test.go).

## Copy the example

Start at the repository root with the Go toolchain from `go.mod` and goctl 1.11.0 on PATH.
This copies the Bearer API commands, migrations, verification SQL, platform packages
and their unit tests into a new module. To also include browser sign-in, copy
`examples/booking/site` and `internal/platform/identity/browser`; for a Bearer-only
product omit them and supply an enrollment process for new customers.

```sh
set -e
export GOENV=off GOWORK=off GOTOOLCHAIN=local
product=$(mktemp -d)
platform=internal/platform
app=services/booking
src=examples/booking
mkdir -p "$product/$app/internal/handler" "$product/$app/internal/types" "$product/$platform/identity" "$product/deploy"
cp LICENSE go.mod go.sum "$product/"
cp deploy/postgres.sql "$product/deploy/"
cp "$src"/*.go "$src/booking.api" "$src/verify.sql" "$product/$app/"
cp -R "$src/cmd" "$src/migrations" "$product/$app/"
cp -R "$src/internal/app" "$src/internal/svc" "$product/$app/internal/"
cp "$src/internal/handler/counthandler.go" "$src/internal/handler/reservations.go" "$product/$app/internal/handler/"
for package in endpoint idempotency runtime secretfile tlsroots postgres telemetry web; do
  cp -R "$platform/$package" "$product/$platform/"
done
cp -R "$platform/identity/bearer" "$product/$platform/identity/"
cd "$product"
go mod edit -module=example.org/booking
find services internal -name '*.go' -exec perl -pi -e \
  's!example\.com/backend/examples/booking!example.org/booking/services/booking!g; s!example\.com/backend/!example.org/booking/!g' {} +
stage=$(mktemp -d)
stage=$(cd "$stage" && pwd -P)
mkdir -p "$stage/$app"
cp "$app/booking.api" "$stage/$app/"
awk '/^(module|go) /' go.mod > "$stage/go.mod"
(
  cd "$stage"
  go work init .
  HOME="$stage" TMPDIR="$stage" GOWORK="$stage/go.work" goctl api go --api "$app/booking.api" --dir "$app"
)
cp "$stage/$app/internal/handler/routes.go" "$app/internal/handler/"
cp "$stage/$app/internal/types/types.go" "$app/internal/types/"
rm -rf "$stage"
go mod tidy
go mod verify
go build -mod=readonly ./...
go vet -mod=readonly ./...
go test -mod=readonly -race -count=1 ./...
bin=$(mktemp -d)
go build -mod=readonly -o "$bin/api" "./$app/cmd/api"
go build -mod=readonly -o "$bin/migrate" "./$app/cmd/migrate"
go list -deps "./$app/cmd/api"
go version -m "$bin/api" "$bin/migrate"
(cd "$app" && "$bin/migrate" --plan)
```

Check that `$bin/api` excludes `identity/browser`, `oauth2`, `river`, `nats`,
`goose` and the template's test fixtures, and that only `$bin/migrate` includes
`goose`. Keep the resulting module files and copied platform unit tests so later
platform fixes can be verified directly in the product. Regenerate from
`booking.api` in a temporary workspace with goctl when changing the contract,
copying back only `internal/handler/routes.go` and `internal/types/types.go`.
To add confirmation emails on River without NATS, continue with the
[mail extension guide](jobs/README.md#copy-and-run).

## Verify in the template

From the repository root run the following. The integration suite needs a
local Docker socket for disposable PostgreSQL and starts its own TLS issuer.
Keep [integration](integration/) and the test fixtures outside product code.

```sh
just generate http
go test -count=1 -race ./examples/booking/...
go test -count=1 -race -tags=integration ./examples/booking/integration
go test -count=1 -race -tags=integration -run '^TestBookingAdoption$' ./tests/adoption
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
The tests inspect committed rows from a separate pool. `TestBookingContention` uses an application pool with a Repeatable Read default and verifies that the write selects Read Committed. It waits for real lock contention before commit, revocation and cancellation. `TestBookingReadiness` verifies loss and recovery of the required grants. `TestBookingBaseMigration` verifies applying [00001_booking.sql](migrations/00001_booking.sql) and [00002_grants.sql](migrations/00002_grants.sql) against [verify.sql](verify.sql) before adding jobs. `TestBookingProtectedAPI` verifies startup grant checks on the TLS server and `401` Bearer challenges on unauthenticated `404`/`405` requests. [TestBookingBrowserReadOnlyContract](integration/http_test.go) verifies that `site.New` serves browser reads with a read-only reservation database role and rejects `POST /v1/reservations` with `404` and zero writes before and after login; [TestBookingProtectedHTTPBoundary](integration/http_test.go) verifies mounted TLS 1.3 Bearer reads, writes, revocations, `404`/`405`, JSON spoofing, media-type and body-size rejections with zero rows created. [TestBookingAdoption](../../tests/adoption/booking_delivery_test.go) builds and runs the copied base and mail binaries in an independent module.

## Provision the database

Provision a PostgreSQL database with [deploy/postgres.sql](../../deploy/postgres.sql)
(`-v owner=booking -v roles=app` for base Booking, or `-v roles=app,worker`
when enabling mail), SCRAM-SHA-256 passwords and verified TLS
(`sslmode=verify-full`, no ambient `PG*` environment variables, as required by
[postgres.NewPool](../../internal/platform/postgres/pool.go)).
For base Booking (`-v roles=app`), run [cmd/migrate](cmd/migrate/main.go) from
the booking directory to apply [00001_booking.sql](migrations/00001_booking.sql)
and [00002_grants.sql](migrations/00002_grants.sql) and verify
[verify.sql](verify.sql). When enabling mail (`-v roles=app,worker`), run
[jobs/cmd/migrate](jobs/cmd/migrate/main.go) instead so River,
[00003_river.sql](jobs/migrations/00003_river.sql) and both `verify.sql` files
are checked together.
After verification succeeds, assign SCRAM-SHA-256 passwords and run
`GRANT CONNECT ON DATABASE booking TO booking_app` (and `booking_worker` when
enabling mail) before starting runtime processes; see
[PostgreSQL provisioning](../../internal/platform/postgres/README.md#select-and-add-a-worker).
For browser sign-in include the platform's
[session](../../internal/platform/identity/browser/schema.sql) and
[attempt](../../internal/platform/identity/browser/attempts.sql) tables and grant
the browser role access to session and attempt storage plus INSERT on customers.
Only the office owner changes room permissions.
Use your own registered origin, client, audience, scopes and key material.
Drain the servers before closing trust and the pool.
