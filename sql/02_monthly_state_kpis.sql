SELECT
    purchase_year,
    purchase_month,
    customer_state,
    SUM(total_orders) AS total_orders,
    ROUND(SUM(total_expected_total), 2) AS gmv,
    ROUND(SUM(total_paid_total), 2) AS paid_total,
    SUM(unique_customers) AS unique_customers,
    ROUND(AVG(mismatch_rate_pct), 2) AS mismatch_rate_pct,
    ROUND(AVG(late_delivery_rate_pct), 2) AS late_delivery_rate_pct
FROM chronosledger.agg_state_monthly_kpis
GROUP BY purchase_year, purchase_month, customer_state
ORDER BY purchase_year, purchase_month, customer_state;
