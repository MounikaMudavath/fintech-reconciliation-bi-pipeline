CREATE OR REPLACE VIEW fintech.vw_reconciliation_bi AS
WITH latest_user_status AS (
    SELECT
        user_id,
        name,
        status AS current_user_status,
        updated_at,
        ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY updated_at DESC) AS rn
    FROM fintech.users_history
),
dedup_logs AS (
    SELECT
        ctid::text AS row_key,
        timestamp,
        tx_date,
        level,
        user_id,
        item_code,
        val_type,
        amount,
        ROW_NUMBER() OVER (
            PARTITION BY timestamp, user_id, item_code, amount
            ORDER BY ctid
        ) AS dup_rn
    FROM fintech.parsed_transactions
)
SELECT
    t.timestamp,
    t.tx_date,
    t.level,
    t.user_id,
    u.name AS user_name,
    COALESCE(u.current_user_status, 'UNREGISTERED_USER') AS user_status,
    t.item_code,
    t.amount AS eur_amount,
    f."EUR_to_USD" AS fx_rate,
    ROUND((t.amount * f."EUR_to_USD")::numeric, 2) AS usd_amount,
    CASE
        WHEN t.dup_rn > 1 THEN 'DUPLICATE_LOG_ENTRY'
        WHEN t.level = 'ERROR' OR t.val_type = 'failed_val' THEN 'FAILED_TRANSACTION'
        WHEN u.user_id IS NULL THEN 'ORPHAN_UNREGISTERED_USER'
        WHEN u.current_user_status IN ('Suspended', 'Pending') THEN 'NON_ACTIVE_USER_TXN'
        WHEN f."EUR_to_USD" IS NULL THEN 'MISSING_FX_RATE'
        ELSE 'VALID_RECONCILED'
    END AS reconciliation_status
FROM dedup_logs t
LEFT JOIN latest_user_status u
    ON t.user_id = u.user_id AND u.rn = 1
LEFT JOIN fintech.fx_rates f
    ON t.tx_date = f.tx_date;
