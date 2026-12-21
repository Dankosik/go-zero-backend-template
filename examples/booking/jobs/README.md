# Send a room booking confirmation email

Use this extension to send a confirmation email after a winning reservation in [Booking](../README.md) while reusing [internal/platform/mail](../../../internal/platform/mail/README.md) unchanged.

Unlike [Invitations](../../invitations/jobs/README.md), Booking applies its own business policy:

* **Recipient:** the reserving employee's email from `app.booking_contacts`, never supplied in the `POST /v1/reservations` body.
* **Window:** 1 hour (`SendWindow = time.Hour`) instead of 24 hours.
* **Recheck before send:** [worker.go](worker/worker.go) reads `app.booking_mail_source` (`FOR SHARE OF r`) and cancels with `reservation_inactive` if the booking disappeared or `room_access_revoked` if the employee lost access to that room before dispatch.
* **Template:** immutable [booking_confirmation v1](worker/templates/) plain-text and HTML templates showing office, room and reservation ID.

## Verify locally

With local Docker, run from the repository root:

```sh
go test -count=1 -race ./examples/booking/...
go test -count=1 -race -tags=integration -run '^TestBookingMailDelivery$' ./examples/booking/integration
```

[TestBookingMailDelivery](../integration/mail_test.go) applies [00001_booking.sql](../migrations/00001_booking.sql) and [00002_river.sql](migrations/00002_river.sql), checks [verify.sql](verify.sql), exercises rollback on missing mail grants, replay without duplicate mail, room revocation, reservation deletion and lost-reply recovery over TLS.
