SELECT
    reconciliation_status,
    COUNT(*) AS row_count,
    ROUND(SUM(expected_total), 2) AS expected_total,
    ROUND(SUM(paid_total), 2) AS paid_total,
    ROUND(SUM(paid_total - expected_total), 2) AS net_difference
FROM chronosledger.fact_order_reconciliation
GROUP BY reconciliation_status
ORDER BY row_count DESC;
