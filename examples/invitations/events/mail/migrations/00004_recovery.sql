-- +goose Up
ALTER TABLE app.inbox_quarantine ADD COLUMN redrive_id uuid
    CHECK (redrive_id IS NOT NULL OR resolution_state IN ('investigating', 'resolved_discarded'));

CREATE TABLE app.inbox_recovery (
    decision_id uuid PRIMARY KEY,
    quarantine_id uuid NOT NULL REFERENCES app.inbox_quarantine (quarantine_id),
    action text NOT NULL CHECK (action IN ('inspect', 'redrive', 'reconcile', 'discard')),
    actor text NOT NULL CHECK (actor <> ''),
    reason text NOT NULL CHECK (reason <> ''),
    dependents text NOT NULL,
    budget bigint NOT NULL CHECK (budget >= 0),
    attempt_id uuid,
    result text NOT NULL CHECK (result IN ('inspected', 'started', 'outcome_unknown', 'applied',
        'rolled_back', 'verified', 'absent', 'conflict', 'discarded', 'refused')),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    CHECK (action <> 'discard' OR dependents <> ''),
    CHECK (action <> 'redrive' OR (budget > 0 AND attempt_id IS NOT NULL AND attempt_id = decision_id)),
    CHECK (action <> 'reconcile' OR attempt_id IS NOT NULL),
    CHECK ((result IN ('started', 'outcome_unknown')) = (finished_at IS NULL))
);

CREATE INDEX inbox_recovery_case ON app.inbox_recovery (quarantine_id);
CREATE UNIQUE INDEX inbox_recovery_active_case ON app.inbox_recovery (quarantine_id)
    WHERE finished_at IS NULL;
GRANT SELECT, INSERT, UPDATE (result, finished_at) ON app.inbox_recovery TO mail_worker;
GRANT UPDATE (resolution_state, redrive_id) ON app.inbox_quarantine TO mail_worker;

ALTER TABLE app.mail_deliveries ADD CONSTRAINT mail_reconciliation_evidence
    CHECK (status <> 'needs_reconciliation' OR
        (last_error_code IS NOT NULL AND finalized_at IS NOT NULL AND uncertain_since IS NOT NULL)) NOT VALID;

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

GRANT SELECT, INSERT ON app.mail_delivery_recovery TO mail_worker;
