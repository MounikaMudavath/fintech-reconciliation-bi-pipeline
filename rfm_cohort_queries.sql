-- NTILE(5) RFM Customer Risk Segmentation
WITH max_dt AS (
    SELECT MAX(DATE(InvoiceDate)) AS ref_date FROM retail_clean
),
customer_metrics AS (
    SELECT
        CAST(CustomerID AS INTEGER) AS customer_id,
        CAST(JULIANDAY((SELECT ref_date FROM max_dt)) - JULIANDAY(MAX(DATE(InvoiceDate))) AS INTEGER) AS recency_days,
        COUNT(DISTINCT InvoiceNo) AS frequency,
        ROUND(SUM(LineTotal), 2) AS monetary
    FROM retail_clean
    GROUP BY CAST(CustomerID AS INTEGER)
),
rfm_scores AS (
    SELECT
        *,
        NTILE(5) OVER (ORDER BY recency_days DESC) AS r_score,
        NTILE(5) OVER (ORDER BY frequency ASC) AS f_score,
        NTILE(5) OVER (ORDER BY monetary ASC) AS m_score
    FROM customer_metrics
)
SELECT
    CASE
        WHEN r_score >= 4 AND f_score >= 4 AND m_score >= 4 THEN 'Champions'
        WHEN r_score >= 3 AND f_score >= 3 THEN 'Loyal Customers'
        WHEN r_score <= 2 AND m_score >= 3 THEN 'High-Risk Inactive (Churn Risk)'
        ELSE 'Occasional / Low-Value'
    END AS customer_segment,
    COUNT(*) AS customers,
    ROUND(SUM(monetary), 2) AS total_revenue
FROM rfm_scores
GROUP BY customer_segment
ORDER BY total_revenue DESC;
