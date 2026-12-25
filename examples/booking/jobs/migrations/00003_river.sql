-- +goose Up
GRANT USAGE ON SEQUENCE app.river_job_id_seq TO booking_app, booking_worker;
GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO booking_app, booking_worker;
GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states), UPDATE (kind)
    ON app.river_job TO booking_app, booking_worker;
GRANT DELETE, UPDATE (attempt, attempted_at, attempted_by, errors, finalized_at, max_attempts, metadata, scheduled_at, state)
    ON app.river_job TO booking_worker;
GRANT SELECT, INSERT, UPDATE (updated_at), DELETE ON app.river_queue TO booking_worker;
GRANT SELECT, INSERT (leader_id, elected_at, expires_at), UPDATE (expires_at), DELETE ON app.river_leader TO booking_worker;

CREATE TABLE app.booking_contacts (
    customer_id uuid PRIMARY KEY REFERENCES app.customers (account_id),
    email text NOT NULL CHECK (email <> '')
);

CREATE TABLE app.mail_deliveries (
    delivery_id uuid PRIMARY KEY CHECK (delivery_id <> '00000000-0000-0000-0000-000000000000'),
    delivery_key text NOT NULL UNIQUE CHECK (delivery_key <> '' AND char_length(delivery_key) <= 256),
    source_kind text NOT NULL CHECK (source_kind <> ''),
    source_id uuid NOT NULL CHECK (source_id <> '00000000-0000-0000-0000-000000000000'),
    template_name text NOT NULL CHECK (template_name <> ''),
    template_version bigint NOT NULL CHECK (template_version > 0),
    send_by timestamptz NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'sent', 'cancelled', 'failed')),
    provider_name text CHECK (provider_name IS NULL OR provider_name <> ''),
    provider_message_id text CHECK (provider_message_id IS NULL OR provider_message_id <> ''),
    attempt_count bigint NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    last_error_code text CHECK (last_error_code IS NULL OR last_error_code <> ''),
    river_job_id bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    finalized_at timestamptz,
    CHECK (status <> 'sent' OR (provider_name IS NOT NULL AND provider_message_id IS NOT NULL AND finalized_at IS NOT NULL)),
    CHECK (status <> 'cancelled' OR finalized_at IS NOT NULL),
    CHECK (status <> 'failed' OR (last_error_code IS NOT NULL AND finalized_at IS NOT NULL))
);

CREATE INDEX mail_deliveries_open_idx ON app.mail_deliveries (created_at)
    WHERE status = 'pending';
CREATE INDEX mail_deliveries_source_idx ON app.mail_deliveries (source_kind, source_id);

GRANT INSERT (delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
    ON app.mail_deliveries TO booking_app, booking_worker;
GRANT SELECT, UPDATE (
    status, provider_name, provider_message_id,
    attempt_count, last_error_code, river_job_id, finalized_at
) ON app.mail_deliveries TO booking_worker;

CREATE VIEW app.booking_mail_source AS
SELECT r.reservation_id,
       bc.email,
       r.office,
       r.room,
       COALESCE(r.room = ANY(m.rooms), false) AS still_eligible
FROM app.reservations r
LEFT JOIN app.booking_contacts bc ON bc.customer_id = r.customer_id
LEFT JOIN app.office_staff m ON m.customer_id = r.customer_id AND m.office = r.office
FOR SHARE OF r;

GRANT SELECT ON app.booking_mail_source TO booking_worker;
