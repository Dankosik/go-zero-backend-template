-- +goose Up
CREATE TABLE app.invitation_created (
    logical_consumer text NOT NULL,
    event_id uuid NOT NULL,
    invitation_id uuid NOT NULL,
    PRIMARY KEY (logical_consumer, event_id),
    FOREIGN KEY (logical_consumer, event_id) REFERENCES app.inbox (logical_consumer, event_id)
);

GRANT SELECT, INSERT ON app.invitation_created TO audit_worker;
