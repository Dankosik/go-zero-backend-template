CREATE TABLE customers (
    account_id uuid PRIMARY KEY DEFAULT gen_random_uuid() CHECK (account_id <> '00000000-0000-0000-0000-000000000000'),
    issuer text COLLATE "C" NOT NULL,
    subject text COLLATE "C" NOT NULL,
    UNIQUE (issuer, subject)
);

CREATE TABLE reservations (
    reservation_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id uuid NOT NULL REFERENCES customers
);
