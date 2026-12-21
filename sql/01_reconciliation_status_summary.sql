SELECT reconciliation_status, COUNT(*) AS order_or_orphan_rows,
       ROUND(SUM(expected_total), 2) AS expected_total,
       ROUND(SUM(paid_total), 2) AS paid_total
FROM chronosledger.fact_order_reconciliation
GROUP BY reconciliation_status
ORDER BY reconciliation_status;
