-- +goose Up
CREATE TABLE app.invitation_accounts (
    issuer text NOT NULL,
    subject text NOT NULL,
    account_id uuid NOT NULL,
    PRIMARY KEY (issuer, subject)
);

CREATE TABLE app.invitations (
    team_id uuid NOT NULL,
    id uuid NOT NULL,
    created_by uuid NOT NULL,
    access_revoked boolean NOT NULL DEFAULT false,
    email text NOT NULL,
    PRIMARY KEY (team_id, id)
);

GRANT SELECT ON app.invitation_accounts TO invitations_app;
GRANT SELECT, INSERT (team_id, id, created_by, email) ON app.invitations TO invitations_app;
