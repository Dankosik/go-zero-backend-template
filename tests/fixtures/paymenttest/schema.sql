CREATE SEQUENCE IF NOT EXISTS app.provider_charge_seq START 1;

CREATE TABLE IF NOT EXISTS app.provider_charges (
    charge_id text PRIMARY KEY,
    merchant_account text NOT NULL,
    merchant_ref text NOT NULL,
    reservation_ref text NOT NULL,
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    currency text NOT NULL,
    request_sha256 bytea NOT NULL CHECK (octet_length(request_sha256) = 32),
    status text NOT NULL CHECK (status IN ('processing', 'succeeded', 'declined')),
    decline_code text,
    visible_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    settled_at timestamptz
);

CREATE INDEX IF NOT EXISTS provider_charges_ref_idx
    ON app.provider_charges (merchant_account, merchant_ref, created_at);
CREATE INDEX IF NOT EXISTS provider_charges_res_idx
    ON app.provider_charges (reservation_ref, created_at);

CREATE TABLE IF NOT EXISTS app.provider_idempotency_keys (
    merchant_account text NOT NULL,
    idempotency_key text NOT NULL,
    request_sha256 bytea NOT NULL CHECK (octet_length(request_sha256) = 32),
    charge_id text NOT NULL REFERENCES app.provider_charges (charge_id),
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (merchant_account, idempotency_key)
);

CREATE TABLE IF NOT EXISTS app.provider_audit_log (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('charge_command', 'status_inquiry')),
    merchant_account text NOT NULL,
    merchant_ref text NOT NULL,
    reservation_ref text NOT NULL DEFAULT '',
    idempotency_key text NOT NULL DEFAULT '',
    http_status bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA app TO provider_app;
GRANT SELECT, INSERT, UPDATE ON app.provider_charges TO provider_app;
GRANT SELECT, INSERT, UPDATE ON app.provider_idempotency_keys TO provider_app;
GRANT SELECT, INSERT ON app.provider_audit_log TO provider_app;
