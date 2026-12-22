-- +goose Up
CREATE TABLE app.inbox (
    logical_consumer text NOT NULL CHECK (logical_consumer <> ''),
    event_id uuid NOT NULL,
    subject text NOT NULL,
    ce_source text NOT NULL,
    ce_type text NOT NULL,
    ce_subject text NOT NULL,
    ce_time_raw text NOT NULL,
    ce_dataschema text NOT NULL,
    ce_entityrevision bigint NOT NULL,
    ce_causationid text NOT NULL,
    payload_sha256 text NOT NULL,
    stream text NOT NULL CHECK (stream <> ''),
    stream_generation text NOT NULL CHECK (stream_generation <> ''),
    stream_sequence bigint NOT NULL CHECK (stream_sequence > 0),
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (logical_consumer, event_id)
);

CREATE TABLE app.inbox_quarantine (
    quarantine_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    logical_consumer text NOT NULL CHECK (logical_consumer <> ''),
    stream text NOT NULL CHECK (stream <> ''),
    stream_generation text NOT NULL CHECK (stream_generation <> ''),
    stream_sequence bigint NOT NULL CHECK (stream_sequence > 0),
    subject text NOT NULL,
    original_headers bytea NOT NULL,
    original_payload bytea NOT NULL,
    payload_sha256 text NOT NULL,
    event_id uuid,
    failure_class text NOT NULL,
    failure_code text NOT NULL,
    first_seen_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_seen_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    attempt_count bigint NOT NULL DEFAULT 1,
    recovery_deadline timestamptz,
    resolution_state text NOT NULL DEFAULT 'investigating' CHECK (resolution_state IN
        ('investigating', 'redrive_requested', 'outcome_unknown', 'resolved_redriven', 'resolved_discarded')),
    redrive_id uuid,
    CHECK (redrive_id IS NOT NULL OR resolution_state IN ('investigating', 'resolved_discarded')),
    UNIQUE (logical_consumer, stream, stream_generation, stream_sequence)
);

CREATE TABLE app.inbox_recovery (
    decision_id uuid PRIMARY KEY,
    quarantine_id uuid NOT NULL REFERENCES app.inbox_quarantine (quarantine_id),
    action text NOT NULL CHECK (action IN ('inspect', 'redrive', 'reconcile', 'discard')),
    actor text NOT NULL CHECK (actor <> ''),
    reason text NOT NULL CHECK (reason <> ''),
    dependents text NOT NULL,
    budget bigint NOT NULL CHECK (budget >= 0),
    attempt_id uuid,
    result text NOT NULL CHECK (result IN ('inspected', 'started', 'outcome_unknown', 'applied',
        'rolled_back', 'verified', 'absent', 'conflict', 'discarded', 'refused')),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    CHECK (action <> 'discard' OR dependents <> ''),
    CHECK (action <> 'redrive' OR (budget > 0 AND attempt_id IS NOT NULL AND attempt_id = decision_id)),
    CHECK (action <> 'reconcile' OR attempt_id IS NOT NULL),
    CHECK ((result IN ('started', 'outcome_unknown')) = (finished_at IS NULL))
);

CREATE INDEX inbox_recovery_case ON app.inbox_recovery (quarantine_id);
CREATE UNIQUE INDEX inbox_recovery_active_case ON app.inbox_recovery (quarantine_id)
    WHERE finished_at IS NULL;

CREATE TABLE app.inbox_subscription (
    logical_consumer text NOT NULL CHECK (logical_consumer <> ''),
    stream_generation text NOT NULL CHECK (stream_generation <> ''),
    stream text NOT NULL CHECK (stream <> ''),
    source_created_ns bigint NOT NULL,
    durable text NOT NULL CHECK (durable <> ''),
    subject_filter text NOT NULL CHECK (subject_filter <> ''),
    start_sequence bigint NOT NULL CHECK (start_sequence > 0),
    through_sequence bigint NOT NULL DEFAULT 0 CHECK (through_sequence >= 0),
    pending_sequences bigint[] NOT NULL DEFAULT '{}',
    earliest_deadline timestamptz,
    completed_at timestamptz,
    duration_ms bigint,
    pass_count bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (logical_consumer, stream_generation)
);

CREATE TABLE app.inbox_reconcile_gaps (
    logical_consumer text NOT NULL,
    stream_generation text NOT NULL,
    from_sequence bigint NOT NULL CHECK (from_sequence > 0),
    to_sequence bigint NOT NULL CHECK (to_sequence >= from_sequence),
    detected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    reason text NOT NULL,
    state text NOT NULL DEFAULT 'open',
    resolved_by text,
    resolved_at timestamptz,
    note text,
    PRIMARY KEY (logical_consumer, stream_generation, from_sequence, to_sequence),
    FOREIGN KEY (logical_consumer, stream_generation)
        REFERENCES app.inbox_subscription (logical_consumer, stream_generation),
    CHECK ((state = 'open' AND resolved_by IS NULL AND resolved_at IS NULL AND note IS NULL)
        OR (state IN ('verified', 'disposed') AND resolved_at IS NOT NULL
            AND coalesce(btrim(resolved_by), '') <> '' AND coalesce(btrim(note), '') <> ''))
);

GRANT SELECT (tenant_id, sku, available), UPDATE (available) ON app.stock_item TO inventory_worker;
GRANT SELECT (tenant_id, reservation_id, order_id, principal_id, request_key, sku, quantity, created_at)
    ON app.stock_reservation TO inventory_worker;
GRANT SELECT (tenant_id, reservation_id, principal_id, request_key, outcome, reason, evidence_ref, decided_at),
    INSERT (tenant_id, reservation_id, principal_id, request_key, outcome, reason, evidence_ref)
    ON app.stock_reservation_decision TO inventory_worker;

GRANT SELECT, INSERT ON app.inbox TO inventory_worker;
GRANT SELECT, INSERT, UPDATE (last_seen_at, attempt_count, resolution_state, redrive_id)
    ON app.inbox_quarantine TO inventory_worker;
GRANT SELECT, INSERT, UPDATE (result, finished_at) ON app.inbox_recovery TO inventory_worker;
GRANT SELECT, INSERT, UPDATE (through_sequence, pending_sequences, earliest_deadline, completed_at, duration_ms, pass_count)
    ON app.inbox_subscription TO inventory_worker;
GRANT SELECT, INSERT (logical_consumer, stream_generation, from_sequence, to_sequence, reason)
    ON app.inbox_reconcile_gaps TO inventory_worker;
