SELECT purchase_year, purchase_month, customer_state,
       COUNT_IF(is_late_delivery = true) AS late_deliveries,
       COUNT_IF(is_late_delivery IS NOT NULL) AS delivered_orders,
       ROUND(100.0 * COUNT_IF(is_late_delivery = true) /
         NULLIF(COUNT_IF(is_late_delivery IS NOT NULL), 0), 2) AS late_rate_pct
FROM chronosledger.fact_order_reconciliation
WHERE reconciliation_status <> 'ORPHAN_PAYMENT'
GROUP BY purchase_year, purchase_month, customer_state
ORDER BY purchase_year, purchase_month, customer_state;
