CREATE TABLE IF NOT EXISTS payments (
    id SERIAL PRIMARY KEY,
    order_id TEXT NOT NULL UNIQUE,
    pan TEXT NOT NULL,
    amount NUMERIC NOT NULL,
    status TEXT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL
);

CREATE ROLE vault_admin WITH LOGIN PASSWORD 'egor' CREATEROLE;
GRANT CONNECT ON DATABASE payments_db TO vault_admin;
ALTER TABLE payments OWNER TO vault_admin;
ALTER SEQUENCE payments_id_seq OWNER TO vault_admin;
