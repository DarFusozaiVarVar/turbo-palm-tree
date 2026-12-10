-- Initial schema and seed data for Lab 4.
-- Applied by config/init_HA-system.sh on the current Patroni leader.
-- The application also creates this table on startup, so the script is safe
-- to run more than once.

CREATE TABLE IF NOT EXISTS lab4_users (
    id          SERIAL PRIMARY KEY,
    name        VARCHAR(100) NOT NULL,
    email       VARCHAR(200) NOT NULL UNIQUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO lab4_users (name, email)
VALUES ('seed user', 'seed@example.com')
ON CONFLICT (email) DO NOTHING;

-- Force a WAL switch so the seed row reaches the replicas quickly.
SELECT pg_switch_wal();
