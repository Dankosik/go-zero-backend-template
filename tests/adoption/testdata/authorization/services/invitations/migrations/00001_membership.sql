-- +goose Up
CREATE TABLE app.team_members (
    team_id uuid NOT NULL,
    account_id uuid NOT NULL,
    active boolean NOT NULL,
    can_invite boolean NOT NULL,
    can_read_invitations boolean NOT NULL,
    lock_anchor boolean GENERATED ALWAYS AS (true) VIRTUAL,
    PRIMARY KEY (team_id, account_id)
);

GRANT SELECT (team_id, account_id, active, can_invite, can_read_invitations),
    UPDATE (lock_anchor) ON app.team_members TO invitations_app;
