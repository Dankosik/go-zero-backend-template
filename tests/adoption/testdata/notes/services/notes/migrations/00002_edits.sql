-- +goose Up
CREATE TABLE app.edit (
    space_id bigint NOT NULL,
    actor bigint NOT NULL,
    op uuid NOT NULL CHECK (op <> '00000000-0000-0000-0000-000000000000'),
    note_id bigint NOT NULL CHECK (note_id > 0),
    expected bigint NOT NULL CHECK (expected BETWEEN 1 AND 9223372036854775806),
    title text NOT NULL CHECK (octet_length(title) BETWEEN 1 AND 512),
    PRIMARY KEY (space_id, actor, op)
);

GRANT UPDATE (title, revision) ON app.note TO notes_app;
GRANT SELECT, INSERT ON app.edit TO notes_app;
