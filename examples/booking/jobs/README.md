# Send a room booking confirmation email

Sends confirmation mail after a winning [Booking](../README.md) reservation, reusing [`internal/platform/mail`](../../../internal/platform/mail/README.md) unchanged without a broker or NATS.

Booking policy (vs [Invitations](../../invitations/jobs/README.md)):

* **Recipient & window:** employee email from `app.booking_contacts` (never `POST /v1/reservations`); `SendWindow = time.Hour` (vs 24h).
* **Pre-send recheck ([`prepare.go`](prepare/prepare.go)):** queries `app.booking_mail_source` (`LEFT JOIN` `app.booking_contacts` & `app.office_staff`, `FOR SHARE OF r`):
  * Deleted reservation (`pgx.ErrNoRows`) -> `cancelled` (`reservation_inactive`).
  * Revoked room access / removed staff (`still_eligible = false`) -> `cancelled` (`room_access_revoked`).
  * Missing contact (`email IS NULL`) on eligible booking -> `retryable` (`mail_recipient_missing`) until `send_by` (restoring contact sends under same logical `delivery_id`; past `send_by` -> `expired`).
* **Templates & processes:** immutable [`booking_confirmation` v1](prepare/templates/) text/HTML templates (office, room, reservation ID). [`cmd/worker`](cmd/worker/main.go) passes `prepare.{CheckSourceAccess,Prepare}` to [`resendworker.Local`](../../../internal/platform/mail/resendworker/worker.go) (`jobs.MainWith`, grant checks, `mail` queue; multi-queue callers may register [`mailworker.Worker`](../../../internal/platform/mail/worker/worker.go)). [`cmd/mail-recover`](cmd/mail-recover/main.go) reuses [`mailrecover`](../../../internal/platform/mail/recover/README.md) for audited `retry`, `retry_idempotent`, `confirm_accepted`, `dispose`, and `reissue` decisions in `app.mail_delivery_recovery`.

## Copy and run

Start after [base Booking](../README.md#copy-the-example) (`$product`, `$app=services/booking`) per the [copy workflow](../../../docs/development/README.md#use-a-pattern-in-a-product) and [shared rules](../../README.md#shared-rules-for-all-examples):

* **Copy & rewrite:** copy `examples/booking/jobs` -> `$app/jobs` and `internal/platform/{jobs,mail,providerhttp,recovery}` -> `internal/platform/`; rewrite Go imports and `$app/jobs/cmd/worker/main.go`'s default path (`examples/booking/.../worker.yaml` -> `services/booking/.../worker.yaml`).
* **Pin & build:** `go get github.com/riverqueue/river@v0.51.2 github.com/riverqueue/river/riverdriver/riverpgxv5@v0.51.2`, tidy/verify/test, build `./$app/jobs/cmd/{api,migrate,worker,mail-recover}`, inspect `go list -deps` / `go version -m`.
* **Excluded deps:** `jobs/cmd/api` excludes `nats`, `goose`, `mail/{resend,resendworker,worker,template}`, `providerhttp`; `worker` excludes `nats`, `goose`, `go-zero/rest`.

1. **Provision `booking_worker`:** upfront (`deploy/postgres.sql -v owner=booking -v roles=app,worker`) or incrementally (`CREATE ROLE booking_worker LOGIN`, `GRANT USAGE ON SCHEMA app TO booking_worker`, `ALTER ROLE booking_worker IN DATABASE booking SET search_path = app, pg_temp`); see [PostgreSQL setup](../../../internal/platform/postgres/README.md#select-and-add-a-worker).
2. **Migrate & grant:** run `jobs/cmd/migrate` from `$app` as `booking_migrator` (`DATA_ADDRESS`, `DATA_CA_FILE`, `DATA_PASSWORD_FILE`): fresh DB -> `applied=3` (`00001..`[`00003_river.sql`](migrations/00003_river.sql)), existing base DB -> `applied=1` after River versions, checking both [`verify.sql`](verify.sql). Set SCRAM-SHA-256 passwords and `GRANT CONNECT ON DATABASE booking TO booking_worker` (+ `booking_app` if fresh).
3. **Run:** configure [`worker.yaml`](cmd/worker/worker.yaml) (`booking_worker`, Resend or TLS stub `CAFile`) and [`booking.yaml`](../cmd/api/booking.yaml) (`booking_app`); start both with `-f` ([`jobs/cmd/api`](cmd/api/main.go) wires [`producer.New`](producer/enqueue.go) into [`app.Run`](../internal/app/server.go)).

## Verify locally

```sh
go test -count=1 -race ./examples/booking/...
go test -count=1 -race -tags=integration -run '^TestBooking(BaseMigration|ProtectedAPI|MailDelivery|MailRecovery|HTTPAndRPCMailDelivery)$' ./examples/booking/integration
go test -count=1 -race -tags=integration -run '^TestBookingAdoption$' ./tests/adoption
```

| Test | File | Coverage |
| --- | --- | --- |
| `TestBookingMailDelivery` | [mail_test.go](../integration/mail_test.go) | Migrations/`verify.sql`, grant rollback, replay dedupe, room/staff/booking revocation, missing-contact retry before `send_by`, expiry, TLS lost-reply recovery. |
| `TestBookingMailRecovery` | [mail_recovery_test.go](../integration/mail_recovery_test.go) | Restored contact, guarded reissue after expiry/rejection, changed recipient after lost reply. |
| `TestBookingAdoption` | [booking_delivery_test.go](../../../tests/adoption/booking_delivery_test.go) | Copied API, migrator, worker over TLS with disposable PG and HTTPS mail stub. |
