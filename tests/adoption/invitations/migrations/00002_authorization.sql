-- +goose Up
LOCK TABLE app.invitation IN ACCESS EXCLUSIVE MODE;
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (TABLE app.invitation) THEN
        RAISE EXCEPTION 'Reconcile existing invitations, actor identities and operation keys before switching writers';
    END IF;
END $$;
-- +goose StatementEnd
REVOKE ALL ON app.invitation FROM invitations_app;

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

CREATE TABLE app.invitation_accounts (
    issuer text NOT NULL,
    subject text NOT NULL,
    account_id uuid NOT NULL,
    PRIMARY KEY (issuer, subject)
);

GRANT SELECT ON app.invitation_accounts TO invitations_app;

CREATE TABLE app.invitations (
    team_id uuid NOT NULL CHECK (team_id <> '00000000-0000-0000-0000-000000000000'),
    id uuid PRIMARY KEY CHECK (id <> '00000000-0000-0000-0000-000000000000'),
    created_by uuid NOT NULL CHECK (created_by <> '00000000-0000-0000-0000-000000000000'),
    access_revoked boolean NOT NULL DEFAULT false,
    email text NOT NULL CHECK (email <> '')
);

GRANT SELECT (team_id, id, created_by, access_revoked, email),
    INSERT (team_id, id, created_by, email) ON app.invitations TO invitations_app;

CREATE TABLE app.request_receipt (
    tenant_id uuid NOT NULL,
    principal_id uuid NOT NULL,
    operation text NOT NULL CHECK (operation <> ''),
    idempotency_key uuid NOT NULL CHECK (idempotency_key <> '00000000-0000-0000-0000-000000000000'),
    comparison_version bigint NOT NULL CHECK (comparison_version > 0),
    intent jsonb NOT NULL,
    response_version bigint NOT NULL CHECK (response_version > 0),
    http_status bigint NOT NULL CHECK (http_status BETWEEN 200 AND 299),
    response jsonb NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)
);

GRANT SELECT, INSERT ON app.request_receipt TO invitations_app;
