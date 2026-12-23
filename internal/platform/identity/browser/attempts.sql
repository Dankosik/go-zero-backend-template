-- Schema-agnostic template: products qualify or target via search_path.
-- squawk-ignore require-table-schema
CREATE TABLE identity_attempts (
    state_hash bytea PRIMARY KEY,
    binding_hash bytea NOT NULL UNIQUE,
    issuer text NOT NULL,
    client_id text NOT NULL,
    origin text NOT NULL,
    signing_out boolean NOT NULL,
    previous bytea,
    verifier text NOT NULL,
    nonce text NOT NULL,
    claimed boolean NOT NULL DEFAULT false,
    expires_at timestamptz NOT NULL
);
REVOKE ALL ON identity_attempts FROM PUBLIC;
CREATE INDEX identity_attempts_expiry ON identity_attempts (expires_at);
