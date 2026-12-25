-- +goose Up
CREATE TABLE app.projection (
    logical_consumer text NOT NULL,
    entity uuid NOT NULL,
    product_id uuid NOT NULL,
    quantity bigint NOT NULL CHECK (quantity BETWEEN 1 AND 2147483647),
    revision bigint NOT NULL CHECK (revision > 0),
    PRIMARY KEY (logical_consumer, entity)
);

CREATE TABLE app.projection_changes (
    logical_consumer text NOT NULL,
    event_id uuid NOT NULL,
    entity uuid NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    delivery jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'applied', 'conflict')),
    continuation_id uuid UNIQUE,
    publication_job_id bigint UNIQUE,
    publication_binding bytea CHECK (octet_length(publication_binding) = 32),
    PRIMARY KEY (logical_consumer, event_id),
    UNIQUE (logical_consumer, entity, revision),
    CHECK ((status = 'applied') = (continuation_id IS NOT NULL)),
    CHECK ((status = 'applied') = (publication_job_id IS NOT NULL)),
    CHECK ((status = 'applied') = (publication_binding IS NOT NULL))
);

CREATE INDEX projection_changes_pending ON app.projection_changes (logical_consumer, received_at)
    WHERE status='pending';

CREATE VIEW app.pending_event AS
    SELECT logical_consumer, event_id, entity, revision, delivery, received_at,
           'missing_predecessor'::text AS cause, revision - 1 AS expected_predecessor
    FROM app.projection_changes WHERE status = 'pending';

GRANT SELECT, INSERT, UPDATE (quantity, revision) ON app.projection TO projection_worker;
GRANT SELECT, INSERT, UPDATE (status, continuation_id, publication_job_id, publication_binding)
    ON app.projection_changes TO projection_worker;
GRANT SELECT ON app.pending_event TO projection_worker;
