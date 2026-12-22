-- +goose Up
GRANT USAGE ON SEQUENCE app.river_job_id_seq TO payments_app, payments_worker;
GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO payments_app, payments_worker;
GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states), UPDATE (kind)
    ON app.river_job TO payments_app, payments_worker;
GRANT DELETE, UPDATE (attempt, attempted_at, attempted_by, errors, finalized_at, max_attempts, metadata, scheduled_at, state)
    ON app.river_job TO payments_worker;
GRANT SELECT, INSERT, UPDATE (updated_at), DELETE ON app.river_queue TO payments_worker;
GRANT SELECT, INSERT (leader_id, elected_at, expires_at), UPDATE (expires_at), DELETE ON app.river_leader TO payments_worker;

CREATE TABLE app.request_receipt (
    tenant_id uuid NOT NULL,
    principal_id uuid NOT NULL,
    operation text NOT NULL CHECK (operation <> ''),
    idempotency_key uuid NOT NULL CHECK (idempotency_key <> '00000000-0000-0000-0000-000000000000'),
    comparison_version bigint NOT NULL CHECK (comparison_version > 0),
    intent jsonb NOT NULL,
    response_version bigint NOT NULL CHECK (response_version > 0),
    http_status bigint NOT NULL CHECK (http_status BETWEEN 200 AND 299),
    response jsonb NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)
);

GRANT SELECT, INSERT ON app.request_receipt TO payments_app;

CREATE TABLE app.payments (
    payment_id uuid PRIMARY KEY CHECK (payment_id <> '00000000-0000-0000-0000-000000000000'),
    tenant_id uuid NOT NULL CHECK (tenant_id <> '00000000-0000-0000-0000-000000000000'),
    principal_id uuid NOT NULL CHECK (principal_id <> '00000000-0000-0000-0000-000000000000'),
    reservation_id uuid NOT NULL CHECK (reservation_id <> '00000000-0000-0000-0000-000000000000'),
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    payment_token text CHECK (payment_token IS NULL OR (payment_token <> '' AND char_length(payment_token) <= 256)),
    pay_by timestamptz NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN (
        'pending', 'retryable', 'dispatching', 'reconciling',
        'uncertain', 'processing', 'succeeded', 'declined', 'needs_reconciliation'
    )),
    dedupe_scope text CHECK (dedupe_scope IS NULL OR (dedupe_scope <> '' AND char_length(dedupe_scope) <= 512)),
    request_sha256 bytea CHECK (request_sha256 IS NULL OR octet_length(request_sha256) = 32),
    active_attempt_id uuid CHECK (active_attempt_id IS NULL OR active_attempt_id <> '00000000-0000-0000-0000-000000000000'),
    dispatch_count bigint NOT NULL DEFAULT 0 CHECK (dispatch_count >= 0),
    inquiry_count bigint NOT NULL DEFAULT 0 CHECK (inquiry_count >= 0),
    first_dispatched_at timestamptz,
    last_dispatched_at timestamptz,
    last_inquired_at timestamptz,
    uncertain_since timestamptz,
    not_found_since timestamptz,
    provider_name text CHECK (provider_name IS NULL OR provider_name <> ''),
    provider_charge_id text CHECK (provider_charge_id IS NULL OR provider_charge_id <> ''),
    provider_replayed boolean,
    decline_code text CHECK (decline_code IS NULL OR decline_code <> ''),
    evidence_source text CHECK (evidence_source IS NULL OR evidence_source IN (
        'provider_direct', 'provider_inquiry', 'operator_verified', 'operator_asserted', 'pre_send_rejected'
    )),
    outcome_event_id uuid CHECK (outcome_event_id IS NULL OR outcome_event_id <> '00000000-0000-0000-0000-000000000000'),
    last_error_code text CHECK (last_error_code IS NULL OR last_error_code <> ''),
    river_job_id bigint,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finalized_at timestamptz,
    CHECK ((status IN ('dispatching', 'reconciling')) = (active_attempt_id IS NOT NULL)),
    CHECK (status <> 'pending' OR (dispatch_count = 0 AND inquiry_count = 0 AND uncertain_since IS NULL AND provider_charge_id IS NULL AND finalized_at IS NULL)),
    CHECK (status <> 'retryable' OR (uncertain_since IS NULL AND provider_charge_id IS NULL AND finalized_at IS NULL)),
    CHECK (status <> 'dispatching' OR (dedupe_scope IS NOT NULL AND request_sha256 IS NOT NULL AND last_dispatched_at IS NOT NULL)),
    CHECK (status <> 'reconciling' OR (uncertain_since IS NOT NULL OR provider_charge_id IS NOT NULL)),
    CHECK (status <> 'uncertain' OR uncertain_since IS NOT NULL),
    CHECK (status <> 'processing' OR provider_charge_id IS NOT NULL),
    CHECK (status <> 'succeeded' OR (provider_name IS NOT NULL AND provider_charge_id IS NOT NULL AND evidence_source IS NOT NULL AND outcome_event_id IS NOT NULL AND finalized_at IS NOT NULL AND payment_token IS NULL)),
    CHECK (status <> 'declined' OR (decline_code IS NOT NULL AND evidence_source IS NOT NULL AND outcome_event_id IS NOT NULL AND finalized_at IS NOT NULL AND payment_token IS NULL)),
    CHECK (status <> 'needs_reconciliation' OR (last_error_code IS NOT NULL AND finalized_at IS NOT NULL AND uncertain_since IS NOT NULL))
);

CREATE UNIQUE INDEX payments_active_reservation_idx
    ON app.payments (tenant_id, reservation_id)
    WHERE status <> 'declined';
CREATE INDEX payments_open_idx
    ON app.payments (created_at)
    WHERE status NOT IN ('succeeded', 'declined');
CREATE INDEX payments_tenant_reservation_idx
    ON app.payments (tenant_id, reservation_id, created_at);

GRANT SELECT (
    payment_id, tenant_id, principal_id, reservation_id,
    amount_minor, currency, pay_by, status, decline_code,
    created_at, finalized_at
) ON app.payments TO payments_app;
GRANT INSERT (
    payment_id, tenant_id, principal_id, reservation_id,
    amount_minor, currency, payment_token, pay_by
) ON app.payments TO payments_app;

GRANT SELECT, UPDATE (
    payment_token, status, dedupe_scope, request_sha256, active_attempt_id,
    dispatch_count, inquiry_count, first_dispatched_at, last_dispatched_at,
    last_inquired_at, uncertain_since, not_found_since, provider_name,
    provider_charge_id, provider_replayed, decline_code, evidence_source,
    outcome_event_id, last_error_code, river_job_id, finalized_at
) ON app.payments TO payments_worker;

CREATE TABLE app.payment_facts (
    event_id uuid PRIMARY KEY CHECK (event_id <> '00000000-0000-0000-0000-000000000000'),
    payment_id uuid NOT NULL UNIQUE REFERENCES app.payments (payment_id),
    reservation_id uuid NOT NULL CHECK (reservation_id <> '00000000-0000-0000-0000-000000000000'),
    outcome text NOT NULL CHECK (outcome IN ('succeeded', 'declined')),
    provider_name text CHECK (provider_name IS NULL OR provider_name <> ''),
    provider_charge_id text CHECK (provider_charge_id IS NULL OR provider_charge_id <> ''),
    decline_code text CHECK (decline_code IS NULL OR decline_code <> ''),
    evidence_source text NOT NULL CHECK (evidence_source IN (
        'provider_direct', 'provider_inquiry', 'operator_verified', 'operator_asserted', 'pre_send_rejected'
    )),
    decided_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (outcome <> 'succeeded' OR (provider_name IS NOT NULL AND provider_charge_id IS NOT NULL AND decline_code IS NULL)),
    CHECK (outcome <> 'declined' OR decline_code IS NOT NULL)
);

CREATE INDEX payment_facts_reservation_idx ON app.payment_facts (reservation_id, decided_at);

GRANT SELECT, INSERT ON app.payment_facts TO payments_worker;

CREATE TABLE app.payment_recovery (
    decision_id uuid PRIMARY KEY CHECK (decision_id <> '00000000-0000-0000-0000-000000000000'),
    payment_id uuid NOT NULL REFERENCES app.payments (payment_id),
    river_job_id bigint,
    action text NOT NULL CHECK (action IN (
        'requeue_inquiry', 'retry_pre_dispatch', 'confirm_succeeded', 'confirm_declined'
    )),
    actor text NOT NULL CHECK (btrim(actor) <> '' AND char_length(actor) <= 128),
    reason text NOT NULL CHECK (btrim(reason) <> '' AND char_length(reason) <= 512),
    dependent_outcome text NOT NULL DEFAULT '' CHECK (char_length(dependent_outcome) <= 512),
    evidence_ref text NOT NULL DEFAULT '' CHECK (char_length(evidence_ref) <= 256),
    risk_acknowledged boolean NOT NULL DEFAULT false,
    prior_status text NOT NULL CHECK (prior_status IN (
        'pending', 'retryable', 'dispatching', 'reconciling',
        'uncertain', 'processing', 'succeeded', 'declined', 'needs_reconciliation'
    )),
    prior_job_state text NOT NULL CHECK (prior_job_state IN (
        'available', 'cancelled', 'completed', 'discarded',
        'pending', 'retryable', 'running', 'scheduled', 'missing'
    )),
    prior_dispatch_count bigint NOT NULL CHECK (prior_dispatch_count >= 0),
    prior_inquiry_count bigint NOT NULL CHECK (prior_inquiry_count >= 0),
    prior_job_attempt bigint NOT NULL CHECK (prior_job_attempt >= 0),
    provider_name text CHECK (provider_name IS NULL OR provider_name <> ''),
    provider_charge_id text CHECK (provider_charge_id IS NULL OR provider_charge_id <> ''),
    decline_code text CHECK (decline_code IS NULL OR decline_code <> ''),
    verification_mode text NOT NULL DEFAULT 'none' CHECK (verification_mode IN (
        'none', 'provider_retrieved', 'operator_asserted'
    )),
    decided_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (action <> 'confirm_succeeded' OR (provider_name IS NOT NULL AND provider_charge_id IS NOT NULL AND verification_mode <> 'none')),
    CHECK (action <> 'confirm_declined' OR (decline_code IS NOT NULL AND verification_mode <> 'none'))
);

CREATE INDEX payment_recovery_payment_idx ON app.payment_recovery (payment_id, decided_at);

GRANT SELECT, INSERT ON app.payment_recovery TO payments_worker;
