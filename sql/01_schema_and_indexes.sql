CREATE SCHEMA IF NOT EXISTS fintech;

CREATE INDEX IF NOT EXISTS idx_pg_users_uid
    ON fintech.users_history (user_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_pg_tx_uid
    ON fintech.parsed_transactions (user_id);

CREATE INDEX IF NOT EXISTS idx_pg_tx_date
    ON fintech.parsed_transactions (tx_date);
