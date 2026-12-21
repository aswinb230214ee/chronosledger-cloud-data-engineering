SELECT
    order_id,
    customer_id,
    customer_state,
    expected_total,
    paid_total,
    reconciliation_status,
    order_purchase_timestamp
FROM chronosledger.fact_order_reconciliation
WHERE reconciliation_status IN ('UNPAID_PENDING', 'AMOUNT_MISMATCH')
ORDER BY order_purchase_timestamp, order_id;
