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
        ('investigating', 'resolved_redriven', 'resolved_discarded')),
    UNIQUE (logical_consumer, stream, stream_generation, stream_sequence)
);

GRANT SELECT (tenant_id, sku, available), UPDATE (available) ON app.stock_item TO inventory_worker;
GRANT SELECT (tenant_id, reservation_id, order_id, sku, quantity, created_at)
    ON app.stock_reservation TO inventory_worker;
GRANT SELECT (tenant_id, reservation_id, principal_id, request_key, outcome, reason, evidence_ref, decided_at),
    INSERT (tenant_id, reservation_id, principal_id, request_key, outcome, reason, evidence_ref)
    ON app.stock_reservation_decision TO inventory_worker;

GRANT SELECT, INSERT ON app.inbox TO inventory_worker;
GRANT SELECT, INSERT, UPDATE (last_seen_at, attempt_count, resolution_state)
    ON app.inbox_quarantine TO inventory_worker;
