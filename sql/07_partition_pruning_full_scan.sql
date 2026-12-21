-- Baseline query: run this separately and record Data scanned in Athena.
SELECT COUNT(*) AS all_order_rows
FROM chronosledger.fact_order_reconciliation;
