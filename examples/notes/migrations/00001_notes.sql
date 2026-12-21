-- +goose Up
CREATE TABLE app.note (
    space_id bigint NOT NULL,
    id bigint NOT NULL,
    title text NOT NULL CHECK (octet_length(title) BETWEEN 1 AND 512),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    PRIMARY KEY (space_id, id)
);

GRANT SELECT (space_id, id, title, revision) ON app.note TO notes_app;
