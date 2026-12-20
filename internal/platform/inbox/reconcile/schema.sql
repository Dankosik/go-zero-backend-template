-- +goose Up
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

GRANT SELECT, INSERT, UPDATE (through_sequence, pending_sequences, earliest_deadline, completed_at, duration_ms, pass_count)
    ON app.inbox_subscription TO __OWNER___worker;
GRANT SELECT, INSERT (logical_consumer, stream_generation, from_sequence, to_sequence, reason)
    ON app.inbox_reconcile_gaps TO __OWNER___worker;
