# Send a room booking confirmation email

Use this extension to send a confirmation email after a winning reservation in [Booking](../README.md) while reusing [internal/platform/mail](../../../internal/platform/mail/README.md) unchanged.

Unlike [Invitations](../../invitations/jobs/README.md), Booking applies its own business policy:

* **Recipient:** the reserving employee's email from `app.booking_contacts`, never supplied in the `POST /v1/reservations` body.
* **Window:** 1 hour (`SendWindow = time.Hour`) instead of 24 hours.
* **Recheck before send:** [prepare.go](prepare/prepare.go) reads `app.booking_mail_source` (`LEFT JOIN` on `app.booking_contacts` and `app.office_staff` with `FOR SHARE OF r`) and distinguishes three states:
  * Deleted reservation (`pgx.ErrNoRows`) → `cancelled` with `reservation_inactive`.
  * Revoked room access or removed staff membership (`still_eligible = false`) → `cancelled` with `room_access_revoked`.
  * Active booking and valid room access with a missing `app.booking_contacts` row (`email IS NULL`) → `retryable` with `mail_recipient_missing` until `send_by`, so restoring the contact row before the deadline sends the confirmation under the exact same logical `delivery_id` (and missing contacts past `send_by` cancel as `expired`).
* **Template:** immutable [booking_confirmation v1](prepare/templates/) plain-text and HTML templates showing office, room and reservation ID.
* **Operator recovery:** [cmd/mail-recover](cmd/mail-recover/main.go) reuses [prepare.go](prepare/prepare.go) and [mailrecover](../../../internal/platform/mail/recover/README.md) for audited `retry`, `retry_idempotent`, `confirm_accepted`, `dispose` and `reissue` decisions stored in `app.mail_delivery_recovery`.

## Verify locally

With local Docker, run from the repository root:

```sh
go test -count=1 -race ./examples/booking/...
go test -count=1 -race -tags=integration -run '^TestBooking(MailDelivery|MailRecovery|HTTPAndRPCMailDelivery)$' ./examples/booking/integration
```

[TestBookingMailDelivery](../integration/mail_test.go) applies [00001_booking.sql](../migrations/00001_booking.sql) and [00002_river.sql](migrations/00002_river.sql), checks [verify.sql](verify.sql), exercises rollback on missing mail grants, replay without duplicate mail, room revocation, staff removal, reservation deletion, missing-contact retry and recovery before `send_by`, missing-contact expiry and lost-reply recovery over TLS. [TestBookingMailRecovery](../integration/mail_recovery_test.go) exercises `cmd/mail-recover` after missing-contact exhaustion (`retry` blocked until contact repair, then delivered once), `reissue` after `expired` and `422` permanent rejection, and refusal of replay when the contact email changes after an uncertain attempt.
