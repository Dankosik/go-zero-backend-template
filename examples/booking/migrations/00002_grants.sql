-- +goose Up
GRANT SELECT ON app.customers, app.office_staff, app.reservations TO booking_app;
GRANT UPDATE (lock_anchor) ON app.office_staff TO booking_app;
GRANT INSERT ON app.reservations TO booking_app;
