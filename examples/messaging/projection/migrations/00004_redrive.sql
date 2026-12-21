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
GRANT SELECT, INSERT, UPDATE (result, finished_at) ON app.inbox_recovery TO projection_worker;
GRANT UPDATE (resolution_state, redrive_id) ON app.inbox_quarantine TO projection_worker;
