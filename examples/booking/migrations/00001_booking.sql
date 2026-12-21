-- +goose Up
CREATE TABLE customers (
    account_id uuid PRIMARY KEY DEFAULT gen_random_uuid() CHECK (account_id <> '00000000-0000-0000-0000-000000000000'),
    issuer text COLLATE "C" NOT NULL,
    subject text COLLATE "C" NOT NULL,
    UNIQUE (issuer, subject)
);

CREATE TABLE office_staff (
    customer_id uuid PRIMARY KEY REFERENCES customers,
    office text NOT NULL,
    rooms text[] NOT NULL CHECK (array_position(rooms, NULL) IS NULL),
    manages text[] NOT NULL DEFAULT '{}' CHECK (array_position(manages, NULL) IS NULL),
    lock_anchor boolean GENERATED ALWAYS AS (true) VIRTUAL
);

CREATE TABLE reservations (
    reservation_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id uuid NOT NULL REFERENCES customers,
    office text NOT NULL,
    room text NOT NULL,
    request_key uuid NOT NULL,
    UNIQUE (office, customer_id, request_key),
    UNIQUE (office, room)
);
