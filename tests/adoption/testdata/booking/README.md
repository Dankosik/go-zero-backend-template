# Adopt browser sign-in in Booking

Booking allows self-registration. Only a verified login may create a customer.
PostgreSQL enforces one UUID per exact issuer and subject. After an insert or a
conflict, the next statement reads the committed UUID. A later request or a
Bearer token for an unknown customer cannot register anyone.

[booking.go](booking.go) mounts `GET /v1/reservations/count` on two separate
go-zero servers. The site uses a browser session. Its API counterpart requires
a Bearer token for `booking-api` from client `booking-web` with scope
`booking.read`. Both count reservations for the authenticated customer only.
Keep the client secret and session keys on the browser side. The API needs
read access to customers and reservations, plus issuer trust.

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
mkdir -p "$product/$app/internal/handler" "$product/$platform/endpoint" "$product/$platform/local" "$product/$platform/postgres" "$product/$platform/web"
cp LICENSE go.mod go.sum "$product/"
cp "$src"/*.go "$src/booking.api" "$src/schema.sql" "$product/$app/"
cp "$src/internal/handler/counthandler.go" "$product/$app/internal/handler/"
cp -R "$src/internal/svc" "$product/$app/internal/"
cp "$platform"/endpoint/*.go "$product/$platform/endpoint/"
cp "$platform"/local/*.go "$product/$platform/local/"
cp "$platform"/postgres/*.go "$product/$platform/postgres/"
cp "$platform"/web/*.go "$product/$platform/web/"
cp -R "$platform/identity" "$product/$platform/"
cd "$product"
go mod edit -module=example.org/booking
find services internal -name '*.go' -exec perl -pi -e \
  's!example\.com/backend/tests/adoption/testdata/booking!example.org/booking/services/reservations/internal/booking!g; s!example\.com/backend/!example.org/booking/!g' {} +
```

Generate the registration and response type from [booking.api](booking.api).
Keep the product's handler, server construction and tests. Run this block in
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
`go list -deps ./internal/platform/identity` to confirm the Bearer-only package
does not pull `oauth2` or `pgx`.

## Exercise the copied product

Plain `go test` runs the database-free unit tests cleanly without skipping. For
the PostgreSQL flow suite (`-tags=auth`), set `P15_DATABASE_URL` privately to a
disposable PostgreSQL database with permission to create schemas, at least three
pool connections and the default read committed isolation level. The shared
session isolation test also needs permission to create and assume a temporary
role. Keep those permissions exclusive to the test setup. Each test creates and
drops its own schema; tagged PostgreSQL tests fail immediately when
`P15_DATABASE_URL` is absent.

```sh
go build -mod=readonly ./...
go vet -mod=readonly ./...
go vet -mod=readonly -tags=auth ./...
go test -mod=readonly -race -count=1 -v ./...
go test -mod=readonly -tags=auth -race -count=1 -v ./...
```

Check that `TestBooking` passed. It holds a table lock until both callbacks
are waiting to insert the same customer. After release both sessions must
report the same UUID. The test checks the customer's count against another
customer's reservations, rejects a token for `invitations-api`, advances the
provider clock through refresh, logs out, retries the old cookie and signs
in again. The test uses a local TLS issuer and mounted handlers. Browser and
Keycloak deployment checks are separate.

For a real product, apply `internal/platform/identity/browser/schema.sql`,
`internal/platform/identity/browser/attempts.sql` and the product's
[`schema.sql`](schema.sql) through its migration process. Set the application's
search path to its private schema. Grant the browser role access to session
and attempt storage, insert and select on customers and select on reservations.
Use your own registered origin, client, audience, scopes and key material.
Drain the servers before closing trust and the pool.
