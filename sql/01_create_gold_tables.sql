-- Athena DDL templates for the locally generated gold Parquet layout.
-- Replace YOUR_BUCKET with the actual S3 bucket name before running.
-- These tables do not exist until the data is uploaded and this DDL is executed.

CREATE EXTERNAL TABLE IF NOT EXISTS chronosledger.fact_order_reconciliation (
    order_id                         string,
    customer_id                      string,
    order_status                     string,
    order_purchase_timestamp         timestamp,
    order_approved_at                timestamp,
    order_delivered_carrier_date     timestamp,
    order_delivered_customer_date    timestamp,
    order_estimated_delivery_date    timestamp,
    expected_total                   double,
    paid_total                       double,
    customer_unique_id               string,
    customer_state                   string,
    reconciliation_status            string,
    is_late_delivery                 boolean,
    delivery_delay_days              double
)
PARTITIONED BY (
    purchase_year                    int,
    purchase_month                   int
)
STORED AS PARQUET
LOCATION 's3://YOUR_BUCKET/gold/fact_order_reconciliation/';

CREATE EXTERNAL TABLE IF NOT EXISTS chronosledger.agg_state_monthly_kpis (
    customer_state                   string,
    total_orders                     bigint,
    total_expected_total             double,
    total_paid_total                 double,
    unique_customers                 bigint,
    mismatch_orders                  bigint,
    delivered_orders                 bigint,
    late_orders                      bigint,
    mismatch_rate_pct                double,
    late_delivery_rate_pct           double
)
PARTITIONED BY (
    purchase_year                    int,
    purchase_month                   int
)
STORED AS PARQUET
LOCATION 's3://YOUR_BUCKET/gold/agg_state_monthly_kpis/';

CREATE EXTERNAL TABLE IF NOT EXISTS chronosledger.payment_method_breakdown (
    payment_type                     string,
    transaction_count                bigint,
    total_payment_value              double
)
STORED AS PARQUET
LOCATION 's3://YOUR_BUCKET/gold/payment_method_breakdown/';

-- Discover the Hive-style partitions written by pandas/pyarrow.
MSCK REPAIR TABLE chronosledger.fact_order_reconciliation;
MSCK REPAIR TABLE chronosledger.agg_state_monthly_kpis;
