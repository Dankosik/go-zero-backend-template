-- +goose Up
ALTER TABLE app.note ADD COLUMN subtitle text;
GRANT SELECT (subtitle) ON app.note TO notes_app;
