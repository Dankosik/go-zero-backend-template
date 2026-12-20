-- +goose Up
CREATE TABLE app.draft_review (
    event_id uuid PRIMARY KEY REFERENCES app.draft_request(event_id),
    reviewed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
GRANT INSERT, SELECT ON app.draft_review TO orders_worker;
