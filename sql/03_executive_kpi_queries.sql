-- 1. Executive Reconciliation Breakdown
SELECT
    reconciliation_status,
    COUNT(*) AS tx_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS share_pct,
    ROUND(SUM(eur_amount)::numeric, 2) AS total_eur,
    ROUND(SUM(usd_amount)::numeric, 2) AS total_usd
FROM fintech.vw_reconciliation_bi
GROUP BY reconciliation_status
ORDER BY tx_count DESC;

-- 2. Monthly Reconciled vs. Non-Active Exposure Trend
SELECT
    LEFT(tx_date, 7) AS tx_month,
    reconciliation_status,
    COUNT(*) AS tx_count,
    ROUND(SUM(usd_amount)::numeric, 2) AS total_usd
FROM fintech.vw_reconciliation_bi
GROUP BY LEFT(tx_date, 7), reconciliation_status
ORDER BY tx_month, total_usd DESC;

-- 3. Top 10 Suspended/Pending Accounts by Transaction Exposure
SELECT
    user_id,
    user_name,
    user_status,
    COUNT(*) AS tx_count,
    ROUND(SUM(usd_amount)::numeric, 2) AS total_usd_exposure
FROM fintech.vw_reconciliation_bi
WHERE reconciliation_status = 'NON_ACTIVE_USER_TXN'
GROUP BY user_id, user_name, user_status
ORDER BY total_usd_exposure DESC
LIMIT 10;
