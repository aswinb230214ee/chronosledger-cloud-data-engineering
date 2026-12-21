SELECT
    customer_state,
    COUNT(*) AS delivered_orders,
    SUM(CASE WHEN is_late_delivery THEN 1 ELSE 0 END) AS late_orders,
    ROUND(
        100.0 * SUM(CASE WHEN is_late_delivery THEN 1 ELSE 0 END)
        / NULLIF(COUNT(*), 0),
        2
    ) AS late_delivery_rate_pct,
    ROUND(AVG(delivery_delay_days), 2) AS average_delay_days
FROM chronosledger.fact_order_reconciliation
WHERE is_late_delivery IS NOT NULL
  AND reconciliation_status <> 'ORPHAN_PAYMENT'
GROUP BY customer_state
ORDER BY late_delivery_rate_pct DESC;
