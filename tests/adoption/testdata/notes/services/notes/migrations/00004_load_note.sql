-- +goose Up
ALTER TABLE app.note ADD COLUMN load_tag text;
