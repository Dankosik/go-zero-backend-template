# Send a room booking confirmation email

Use this extension to send a confirmation email after a winning reservation in [Booking](../README.md) while reusing [internal/platform/mail](../../../internal/platform/mail/README.md) unchanged and without introducing a broker or NATS.

Unlike [Invitations](../../invitations/jobs/README.md), Booking applies its own business policy:

* **Recipient:** the reserving employee's email from `app.booking_contacts`, never supplied in the `POST /v1/reservations` body.
* **Window:** 1 hour (`SendWindow = time.Hour`) instead of 24 hours.
* **Recheck before send:** [prepare.go](prepare/prepare.go) reads `app.booking_mail_source` (`LEFT JOIN` on `app.booking_contacts` and `app.office_staff` with `FOR SHARE OF r`) and distinguishes three states:
  * Deleted reservation (`pgx.ErrNoRows`) → `cancelled` with `reservation_inactive`.
  * Revoked room access or removed staff membership (`still_eligible = false`) → `cancelled` with `room_access_revoked`.
  * Active booking and valid room access with a missing `app.booking_contacts` row (`email IS NULL`) → `retryable` with `mail_recipient_missing` until `send_by`, so restoring the contact row before the deadline sends the confirmation under the exact same logical `delivery_id` (and missing contacts past `send_by` cancel as `expired`).
* **Template:** immutable [booking_confirmation v1](prepare/templates/) plain-text and HTML templates showing office, room and reservation ID.
* **Worker assembly:** [cmd/worker](cmd/worker/main.go) passes `prepare.CheckSourceAccess` and `prepare.Prepare` to [resendworker.Local](../../../internal/platform/mail/resendworker/worker.go), which reuses `jobs.MainWith`, checks source and delivery grants before processing, configures Resend and registers the `mail` queue. Callers combining multiple queues in one registry can still register [mailworker.Worker](../../../internal/platform/mail/worker/worker.go) directly.
* **Operator recovery:** [cmd/mail-recover](cmd/mail-recover/main.go) reuses [prepare.go](prepare/prepare.go) and [mailrecover](../../../internal/platform/mail/recover/README.md) for audited `retry`, `retry_idempotent`, `confirm_accepted`, `dispose` and `reissue` decisions stored in `app.mail_delivery_recovery`.

## Copy and run

Start after the [base Booking copy](../README.md#copy-the-example) with `$product` pointing to your product directory, `$app=services/booking`, and the shell at the template root.

```sh
set -e
export GOENV=off GOWORK=off GOTOOLCHAIN=local
platform=internal/platform
cp -R examples/booking/jobs "$product/$app/"
cp -R "$platform/jobs" "$platform/mail" "$platform/providerhttp" "$platform/recovery" "$product/$platform/"
cd "$product"
find "$app/jobs" "$platform/jobs" "$platform/mail" "$platform/providerhttp" "$platform/recovery" -name '*.go' -exec perl -pi -e \
  's!example\.com/backend/examples/booking!example.org/booking/services/booking!g; s!example\.com/backend/!example.org/booking/!g' {} +
perl -pi -e 's!examples/booking/jobs/cmd/worker/worker\.yaml!services/booking/jobs/cmd/worker/worker.yaml!g' \
  "$app/jobs/cmd/worker/main.go"
go get github.com/riverqueue/river@v0.51.2 github.com/riverqueue/river/riverdriver/riverpgxv5@v0.51.2
go mod tidy
go mod verify
go test -mod=readonly -race -count=1 ./...
bin=$(mktemp -d)
go build -mod=readonly -o "$bin/api" "./$app/jobs/cmd/api"
go build -mod=readonly -o "$bin/migrate" "./$app/jobs/cmd/migrate"
go build -mod=readonly -o "$bin/worker" "./$app/jobs/cmd/worker"
go build -mod=readonly -o "$bin/mail-recover" "./$app/jobs/cmd/mail-recover"
go list -deps "./$app/jobs/cmd/api"
go list -deps "./$app/jobs/cmd/worker"
go version -m "$bin/api" "$bin/migrate" "$bin/worker"
```

Verify that `jobs/cmd/api` excludes `nats`, `goose`, `mail/resend`, `mail/resendworker`, `mail/worker`, `mail/template` and `providerhttp`, and that `worker` excludes `nats`, `goose` and `go-zero/rest`.

1. Provision `booking_worker` (either upfront via `deploy/postgres.sql -v owner=booking -v roles=app,worker`, or incrementally on an existing base database with `CREATE ROLE booking_worker LOGIN`, `GRANT USAGE ON SCHEMA app TO booking_worker`, and `ALTER ROLE booking_worker IN DATABASE booking SET search_path = app, pg_temp`).
2. Run `$bin/migrate` from `$app` with `DATA_ADDRESS`, `DATA_CA_FILE` and `DATA_PASSWORD_FILE` for `booking_migrator`. On a fresh database it reports `applied=3` (`00001_booking.sql`, `00002_grants.sql`, `00003_river.sql`); on an already migrated base database it reports `applied=1` after applying native River versions and verifies both `verify.sql` files.
3. After migrations and `verify.sql` pass, assign SCRAM-SHA-256 passwords and run `GRANT CONNECT ON DATABASE booking TO booking_worker` (and `booking_app` on a fresh database); see [PostgreSQL provisioning](../../../internal/platform/postgres/README.md#select-and-add-a-worker).
4. Configure [worker.yaml](cmd/worker/worker.yaml) for `booking_worker` and your Resend endpoint (or local TLS test stub with `CAFile`), then start `"$bin/worker" -f /path/to/worker.yaml`.
5. Configure [booking.yaml](../cmd/api/booking.yaml) for `booking_app` and start `"$bin/api" -f /path/to/booking.yaml`. [jobs/cmd/api](cmd/api/main.go) wires [producer.New](producer/enqueue.go) into [app.Run](../internal/app/server.go).

## Verify locally

With local Docker, run from the repository root:

```sh
go test -count=1 -race ./examples/booking/...
go test -count=1 -race -tags=integration -run '^TestBooking(BaseMigration|ProtectedAPI|MailDelivery|MailRecovery|HTTPAndRPCMailDelivery)$' ./examples/booking/integration
go test -count=1 -race -tags=integration -run '^TestBookingAdoption$' ./tests/adoption
```

[TestBookingMailDelivery](../integration/mail_test.go) applies [00001_booking.sql](../migrations/00001_booking.sql), [00002_grants.sql](../migrations/00002_grants.sql) and [00003_river.sql](migrations/00003_river.sql), checks [verify.sql](verify.sql), exercises rollback on missing mail grants, replay without duplicate mail, room revocation, staff removal, reservation deletion, missing-contact retry and recovery before `send_by`, missing-contact expiry and lost-reply recovery over TLS. [TestBookingAdoption](../../../tests/adoption/booking_delivery_test.go) exercises the copied standalone API, migrator and worker binaries over TLS against disposable PostgreSQL and a local HTTPS mail fixture.

[TestBookingMailRecovery](../integration/mail_recovery_test.go) covers a restored contact, guarded reissue after expiry or rejection and a changed recipient after a lost reply.
