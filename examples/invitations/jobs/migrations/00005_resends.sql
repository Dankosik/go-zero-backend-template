-- +goose Up
CREATE VIEW app.invitation_resend_source AS
SELECT id, team_id, created_by, access_revoked FROM app.invitations FOR SHARE;
GRANT SELECT ON app.invitation_resend_source TO invitations_app;

CREATE TABLE app.invitation_resends (
    invitation_id uuid PRIMARY KEY REFERENCES app.invitations (id) ON DELETE CASCADE,
    requested_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
GRANT SELECT, INSERT, UPDATE (requested_at) ON app.invitation_resends TO invitations_app;
