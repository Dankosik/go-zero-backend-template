# Adopt sign-in and room reservations in Booking

Self-registration works via verified login only: PostgreSQL enforces one UUID per exact `(issuer, subject)`, and after insert or conflict the next statement reads the committed UUID. Later requests or Bearer tokens for unknown customers cannot register anyone.

## Entry points and write budgets

* **Protected Bearer API ([`booking.NewProtectedAPI`](booking.go), [`cmd/api`](cmd/api/main.go) via [`internal/app`](internal/app/server.go)):** mounts [`booking.api`](booking.api) on TLS 1.3 (`web.NewProtected`); requires a Bearer token for audience `booking-api`, client `booking-web`, scope `booking.read` (including on `404`/`405`). [`booking.yaml`](cmd/api/booking.yaml) sets `TimeoutMillis: 2000`.
* **Local Bearer API ([`booking.NewAPI`](booking.go)):** loopback-only HTTP for local checks.
* **Browser server ([`site.New`](site/server.go)):** browser sign-in, sessions, and read-only `GET /v1/reservations/{count,:id}`; `POST /v1/reservations` is unmounted (`404`). Keep client secret and session keys here.
* **Write budget:** Bearer APIs and [Booking RPC](rpc/server.go) reject `TimeoutMillis <= 600` at startup ([`reserve.go`](internal/svc/reserve.go) needs DB time plus `550 ms` commit + `50 ms` caller; shorter client deadlines still apply). The read-only browser server needs no write budget.

## Reserve a room

Office owners enroll staff in `office_staff` (`rooms`, `manages`; empty arrays allowed, no `NULL` elements; fixed office per customer; row deletion ends access; one slot per exact office-local room name).

* **`POST /v1/reservations` (Bearer API only):** needs `booking.write`, single quoted UUID `Idempotency-Key`, and `application/json` `{"room":"R1"}`; staff with `"R1"` in `rooms` get `201` (`id`, relative `Location`), occupied slots return `409 conflict`.
* **`GET /v1/reservations/:id` (either server):** returns ID and room to the owner with room access or a colleague listing it in `manages`; hidden/absent -> `404`.
* **`GET /v1/reservations/count` (either server):** counts caller's own visible bookings only (`manages` excluded).
* **Locking & replay ([`reservations.go`](internal/handler/reservations.go)):** checks employee before reading key/body and locks the employee row `FOR UPDATE` under Read Committed (serializing writes and revocation). Immutable rows store key, original room, and ID. After lost reply or `500 outcome_unknown`, retry with identical account, room, and key while history is intact: requires access to **both** requested and original rooms (`403` before `422`), returning the same `201` and `Location` without re-occupying. If history is lost, stop retries and reconcile before reopening writes.
* **Readiness:** both servers check the read projection; the API also checks staff lock privilege and replays existing bookings without `INSERT` (verify `INSERT` separately before enabling new writes).
* **RPC & mail:** see [Booking RPC](rpc/README.md) for split HTTP/RPC. For mail, pass identical [delivery settings](internal/svc/servicecontext.go) in `ProtectedAPIConfig.Delivery`, `APIConfig.Delivery`, and `bookingrpc.ServerConfig.Delivery`; [`Reserve`](internal/svc/reserve.go) enqueues only for new bookings in its tx, and cross-transport retries recover the original ([mail extension](jobs/README.md), [mail test](integration/mail_test.go)).

## Copy the example

Follow the [copy and staged `goctl` workflow](../../docs/development/README.md#use-a-pattern-in-a-product) with Go from `go.mod` and `goctl 1.11.0` ([shared rules](../README.md#shared-rules-for-all-examples)):

* **Copy:** `LICENSE`, `go.mod`, `go.sum`, `deploy/postgres.sql`; `examples/booking` -> `services/booking` (`*.go`, `booking.api`, `verify.sql`, `cmd/`, `migrations/`, `internal/{app,svc}`, `internal/handler/{counthandler.go,reservations.go}`); `internal/platform/{endpoint,idempotency,runtime,secretfile,tlsroots,postgres,telemetry,web,identity/bearer}` (keep unit tests). Add `site/` + `identity/browser` for browser sign-in, or omit both for Bearer-only and supply enrollment.
* **Codegen & build:** rename module (`example.org/booking`), rewrite imports, regenerate `booking.api` in a staged `goctl` workspace copying back only `internal/handler/routes.go` and `internal/types/types.go`, build `./services/booking/cmd/{api,migrate}`, run `(cd services/booking && "$bin/migrate" --plan)`, and inspect `go list -deps` / `go version -m`.
* **Excluded deps:** `api` excludes `identity/browser`, `oauth2`, `river`, `nats`, `goose`, and fixtures; only `migrate` includes `goose`. For River mail without NATS, see [mail extension](jobs/README.md#copy-and-run).

## Provision the database

Use [`deploy/postgres.sql`](../../deploy/postgres.sql) (`-v owner=booking -v roles=app`, or `app,worker` with mail), SCRAM-SHA-256 passwords, `sslmode=verify-full`, and no ambient `PG*` env vars ([`postgres.NewPool`](../../internal/platform/postgres/pool.go)):

* From the booking dir, run [`cmd/migrate`](cmd/migrate/main.go) for base ([`00001_booking.sql`](migrations/00001_booking.sql), [`00002_grants.sql`](migrations/00002_grants.sql), [`verify.sql`](verify.sql)), or [`jobs/cmd/migrate`](jobs/cmd/migrate/main.go) for mail (River + [`00003_river.sql`](jobs/migrations/00003_river.sql) + both `verify.sql`).
* After verification, `GRANT CONNECT ON DATABASE booking TO booking_app` (+ `booking_worker` for mail); see [PostgreSQL provisioning](../../internal/platform/postgres/README.md#select-and-add-a-worker).
* Browser sign-in also needs [session](../../internal/platform/identity/browser/schema.sql) and [attempt](../../internal/platform/identity/browser/attempts.sql) tables plus grants on them and `INSERT` on `customers`. Only the office owner changes permissions; supply product origin/client/audience/scopes/keys and drain servers before closing trust and pool.

## Verify in the template

Run from repo root ([shared rules](../README.md#shared-rules-for-all-examples); starts local TLS issuer; browser/Keycloak checks separate):

```sh
just generate http
go test -count=1 -race ./examples/booking/...
go test -count=1 -race -tags=integration ./examples/booking/integration
go test -count=1 -race -tags=integration -run '^TestBookingAdoption$' ./tests/adoption
```

| Test | File | Coverage |
| --- | --- | --- |
| `TestBooking`, `TestBookingReadiness` | [booking_test.go](integration/booking_test.go) | Table-locked concurrent login -> 1 UUID, count isolation, `invitations-api` token rejection, clock refresh, logout/old cookie, re-login; grant loss/recovery. |
| `TestBookingAuthorization`, `TestBookingContention` | [authorization_test.go](integration/authorization_test.go) | Room constraints & isolation (separate pool): `Employee`, `Manager`, `Replay` (R1 revoked/restored, R2 valid, token renewed, recovery w/o `INSERT`); Repeatable Read pool selecting Read Committed under lock contention. |
| `TestBookingBaseMigration`, `TestBookingProtectedAPI` | [mail_test.go](integration/mail_test.go) | Base migration + `verify.sql` pre-jobs; TLS startup grant checks & `401` on unauth `404`/`405`. |
| `TestBookingBrowserReadOnlyContract`, `TestBookingProtectedHTTPBoundary` | [http_test.go](integration/http_test.go) | `site.New` read-only role (`POST` -> `404`, 0 writes); TLS 1.3 Bearer reads/writes/revocations, `404`/`405`, JSON spoofing, media-type & size rejections. |
| `TestBookingAdoption` | [booking_delivery_test.go](../../tests/adoption/booking_delivery_test.go) | Independent module build/run of copied base and mail binaries. |
