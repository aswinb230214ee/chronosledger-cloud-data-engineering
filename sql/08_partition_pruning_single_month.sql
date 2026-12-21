-- Filter on both partition columns. Run separately and compare Data scanned
-- with 07_partition_pruning_full_scan.sql in the Athena query details panel.
SELECT COUNT(*) AS january_2018_order_rows
FROM chronosledger.fact_order_reconciliation
WHERE purchase_year = 2018
  AND purchase_month = 1;
