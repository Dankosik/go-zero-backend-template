-- +goose Up
GRANT SELECT ON app.customers, app.office_staff, app.reservations TO booking_app;
GRANT UPDATE (lock_anchor) ON app.office_staff TO booking_app;
GRANT INSERT ON app.reservations TO booking_app;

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
    status text NOT NULL DEFAULT 'pending' CHECK (status IN (
        'pending', 'dispatching', 'retryable', 'uncertain',
        'accepted', 'cancelled', 'failed_permanent', 'needs_reconciliation'
    )),
    dedupe_scope text CHECK (dedupe_scope IS NULL OR (dedupe_scope <> '' AND char_length(dedupe_scope) <= 512)),
    request_sha256 bytea CHECK (request_sha256 IS NULL OR octet_length(request_sha256) = 32),
    active_attempt_id uuid CHECK (active_attempt_id IS NULL OR active_attempt_id <> '00000000-0000-0000-0000-000000000000'),
    attempt_count bigint NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    first_attempted_at timestamptz,
    last_attempted_at timestamptz,
    uncertain_since timestamptz,
    provider_name text CHECK (provider_name IS NULL OR provider_name <> ''),
    provider_message_id text CHECK (provider_message_id IS NULL OR provider_message_id <> ''),
    provider_replayed boolean,
    cancel_reason text CHECK (cancel_reason IS NULL OR cancel_reason <> ''),
    last_error_code text CHECK (last_error_code IS NULL OR last_error_code <> ''),
    river_job_id bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    accepted_at timestamptz,
    finalized_at timestamptz,
    CHECK ((status = 'dispatching') = (active_attempt_id IS NOT NULL)),
    CHECK (status <> 'pending' OR (attempt_count = 0 AND uncertain_since IS NULL)),
    CHECK (status <> 'dispatching' OR request_sha256 IS NOT NULL),
    CHECK (status <> 'retryable' OR uncertain_since IS NULL),
    CHECK (status <> 'accepted' OR (provider_message_id IS NOT NULL AND accepted_at IS NOT NULL AND finalized_at IS NOT NULL)),
    CHECK (status <> 'cancelled' OR (cancel_reason IS NOT NULL AND finalized_at IS NOT NULL AND uncertain_since IS NULL)),
    CHECK (status <> 'failed_permanent' OR (last_error_code IS NOT NULL AND finalized_at IS NOT NULL AND uncertain_since IS NULL)),
    CHECK (status <> 'uncertain' OR uncertain_since IS NOT NULL),
    CHECK (status <> 'needs_reconciliation' OR (last_error_code IS NOT NULL AND finalized_at IS NOT NULL AND uncertain_since IS NOT NULL))
);

CREATE INDEX mail_deliveries_open_idx ON app.mail_deliveries (created_at)
    WHERE status NOT IN ('accepted', 'cancelled');
CREATE INDEX mail_deliveries_source_idx ON app.mail_deliveries (source_kind, source_id, created_at);

GRANT INSERT (delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
    ON app.mail_deliveries TO booking_app, booking_worker;
GRANT SELECT, UPDATE (
    status, dedupe_scope, request_sha256, active_attempt_id, attempt_count,
    first_attempted_at, last_attempted_at, uncertain_since,
    provider_name, provider_message_id, provider_replayed,
    cancel_reason, last_error_code, river_job_id, accepted_at, finalized_at
) ON app.mail_deliveries TO booking_worker;

CREATE TABLE app.mail_delivery_recovery (
    decision_id uuid PRIMARY KEY CHECK (decision_id <> '00000000-0000-0000-0000-000000000000'),
    delivery_id uuid NOT NULL REFERENCES app.mail_deliveries (delivery_id),
    river_job_id bigint,
    action text NOT NULL CHECK (action IN (
        'retry', 'retry_idempotent', 'confirm_accepted', 'dispose', 'reissue'
    )),
    actor text NOT NULL CHECK (btrim(actor) <> '' AND char_length(actor) <= 128),
    reason text NOT NULL CHECK (btrim(reason) <> '' AND char_length(reason) <= 512),
    dependent_outcome text NOT NULL DEFAULT '' CHECK (char_length(dependent_outcome) <= 512),
    evidence_ref text NOT NULL DEFAULT '' CHECK (char_length(evidence_ref) <= 256),
    risk_acknowledged boolean NOT NULL DEFAULT false,
    prior_status text NOT NULL CHECK (prior_status IN (
        'pending', 'dispatching', 'retryable', 'uncertain',
        'accepted', 'cancelled', 'failed_permanent', 'needs_reconciliation'
    )),
    prior_job_state text NOT NULL CHECK (prior_job_state IN (
        'available', 'cancelled', 'completed', 'discarded',
        'pending', 'retryable', 'running', 'scheduled', 'missing'
    )),
    prior_attempt_count bigint NOT NULL CHECK (prior_attempt_count >= 0),
    prior_job_attempt bigint NOT NULL CHECK (prior_job_attempt >= 0),
    provider_name text CHECK (provider_name IS NULL OR provider_name <> ''),
    provider_message_id text CHECK (provider_message_id IS NULL OR provider_message_id <> ''),
    verification_mode text NOT NULL DEFAULT 'none' CHECK (verification_mode IN (
        'none', 'provider_retrieved', 'operator_asserted'
    )),
    replacement_delivery_id uuid REFERENCES app.mail_deliveries (delivery_id),
    decided_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (action NOT IN ('dispose', 'reissue') OR btrim(dependent_outcome) <> ''),
    CHECK (action <> 'confirm_accepted' OR (provider_name IS NOT NULL AND provider_message_id IS NOT NULL AND verification_mode <> 'none')),
    CHECK (action <> 'reissue' OR replacement_delivery_id IS NOT NULL),
    CHECK (action <> 'reissue' OR prior_status NOT IN ('uncertain', 'dispatching', 'needs_reconciliation') OR risk_acknowledged)
);

CREATE INDEX mail_delivery_recovery_delivery_idx ON app.mail_delivery_recovery (delivery_id, decided_at);
CREATE UNIQUE INDEX mail_delivery_recovery_closed_once
    ON app.mail_delivery_recovery (delivery_id)
    WHERE action IN ('dispose', 'reissue');

GRANT SELECT, INSERT ON app.mail_delivery_recovery TO booking_worker;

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
