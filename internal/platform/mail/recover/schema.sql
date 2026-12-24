-- +goose Up
CREATE TABLE app.mail_delivery_recovery (
    decision_id uuid PRIMARY KEY CHECK (decision_id <> '00000000-0000-0000-0000-000000000000'),
    delivery_id uuid NOT NULL REFERENCES app.mail_deliveries (delivery_id),
    river_job_id bigint,
    action text NOT NULL CHECK (action IN (
        'retry', 'retry_idempotent', 'confirm_accepted', 'dispose', 'reissue'
    )),
    actor text NOT NULL CHECK (btrim(actor) <> '' AND char_length(actor) <= 128),
    reason text NOT NULL CHECK (btrim(reason) <> '' AND char_length(reason) <= 512),
    dependent_outcome text NOT NULL DEFAULT '' CHECK (char_length(dependent_outcome) <= 512),
    evidence_ref text NOT NULL DEFAULT '' CHECK (char_length(evidence_ref) <= 256),
    risk_acknowledged boolean NOT NULL DEFAULT false,
    prior_status text NOT NULL CHECK (prior_status IN (
        'pending', 'dispatching', 'retryable', 'uncertain',
        'accepted', 'cancelled', 'failed_permanent', 'needs_reconciliation'
    )),
    prior_job_state text NOT NULL CHECK (prior_job_state IN (
        'available', 'cancelled', 'completed', 'discarded',
        'pending', 'retryable', 'running', 'scheduled', 'missing'
    )),
    prior_attempt_count bigint NOT NULL CHECK (prior_attempt_count >= 0),
    prior_job_attempt bigint NOT NULL CHECK (prior_job_attempt >= 0),
    provider_name text CHECK (provider_name IS NULL OR provider_name <> ''),
    provider_message_id text CHECK (provider_message_id IS NULL OR provider_message_id <> ''),
    verification_mode text NOT NULL DEFAULT 'none' CHECK (verification_mode IN (
        'none', 'provider_retrieved', 'operator_asserted'
    )),
    replacement_delivery_id uuid REFERENCES app.mail_deliveries (delivery_id),
    decided_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (action NOT IN ('dispose', 'reissue') OR btrim(dependent_outcome) <> ''),
    CHECK (action <> 'confirm_accepted' OR (provider_name IS NOT NULL AND provider_message_id IS NOT NULL AND verification_mode <> 'none')),
    CHECK (action <> 'reissue' OR replacement_delivery_id IS NOT NULL),
    CHECK (action <> 'reissue' OR prior_status NOT IN ('uncertain', 'dispatching', 'needs_reconciliation') OR risk_acknowledged)
);

CREATE INDEX mail_delivery_recovery_delivery_idx ON app.mail_delivery_recovery (delivery_id, decided_at);
CREATE UNIQUE INDEX mail_delivery_recovery_closed_once
    ON app.mail_delivery_recovery (delivery_id)
    WHERE action IN ('dispose', 'reissue');

-- +goose StatementBegin
DO $$
DECLARE
    worker_role text := current_database() || '_worker';
    worker_oid regrole := to_regrole(quote_ident(worker_role));
BEGIN
    IF worker_oid IS NULL OR NOT EXISTS (
        SELECT FROM pg_catalog.pg_namespace n, pg_catalog.aclexplode(n.nspacl) a
        WHERE n.nspname = 'app' AND a.grantee = worker_oid AND a.privilege_type = 'USAGE'
    ) THEN
        RAISE EXCEPTION 'runtime worker role % lacks USAGE on app', worker_role;
    END IF;
    EXECUTE format(
        'GRANT INSERT (delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by) ON app.mail_deliveries TO %I',
        worker_role
    );
    EXECUTE format('GRANT SELECT, INSERT ON app.mail_delivery_recovery TO %I', worker_role);
END $$;
-- +goose StatementEnd
