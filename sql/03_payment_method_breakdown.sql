CREATE OR REPLACE VIEW chronosledger.payment_method_breakdown AS
SELECT payment_type,
       COUNT(*) AS transaction_count,
       ROUND(SUM(payment_value), 2) AS total_payment_value
FROM chronosledger.silver_payments
GROUP BY payment_type;

SELECT * FROM chronosledger.payment_method_breakdown
ORDER BY total_payment_value DESC;
