SELECT
    payment_type,
    transaction_count,
    ROUND(total_payment_value, 2) AS total_payment_value
FROM chronosledger.payment_method_breakdown
ORDER BY total_payment_value DESC;
