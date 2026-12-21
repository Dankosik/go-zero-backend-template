CREATE TABLE employees (
    account_id uuid PRIMARY KEY CHECK (account_id <> '00000000-0000-0000-0000-000000000000'),
    issuer text NOT NULL,
    subject text NOT NULL,
    UNIQUE (issuer, subject)
);

CREATE TABLE confirmations (
    account_id uuid NOT NULL REFERENCES employees,
    value integer NOT NULL
);
