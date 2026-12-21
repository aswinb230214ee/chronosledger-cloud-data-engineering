"""AWS Glue 5.1 Spark + Apache Iceberg ETL for ChronosLedger.

Reads one complete batch from bronze/, quarantines invalid rows, merges clean
rows into Iceberg silver tables and rebuilds the gold reconciliation snapshot.
"""
import json
import sys
import time
import traceback

import boto3
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, DoubleType, IntegerType

ARGS = getResolvedOptions(
    sys.argv,
    ["S3_BUCKET", "BATCH_ID", "MANIFEST_KEY", "DATABASE", "BATCH_TABLE"],
)
BUCKET = ARGS["S3_BUCKET"]
BATCH_ID = ARGS["BATCH_ID"]
MANIFEST_KEY = ARGS["MANIFEST_KEY"]
DATABASE = ARGS["DATABASE"]
BATCH_TABLE = ARGS["BATCH_TABLE"]
WAREHOUSE = f"s3://{BUCKET}/warehouse/"
CATALOG = "glue_catalog"

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
s3 = boto3.client("s3")
ddb = boto3.resource("dynamodb").Table(BATCH_TABLE)
started = time.time()

DATE_FORMATS = ["yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd", "yyyy-MM-dd'T'HH:mm:ss", "yyyy-MM-dd'T'HH:mm:ss.SSSX"]
ORDERS_DATES = ["order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date"]
TABLE_SPEC = {
    "orders": {"keys": ["order_id"], "dates": ORDERS_DATES, "required": ["order_id", "customer_id", "order_status", "order_purchase_timestamp"]},
    "order_items": {"keys": ["order_id", "order_item_id"], "dates": ["shipping_limit_date"], "required": ["order_id", "order_item_id", "price", "freight_value"]},
    "payments": {"keys": ["order_id", "payment_sequential"], "dates": [], "required": ["order_id", "payment_sequential", "payment_value"]},
    "customers": {"keys": ["customer_id"], "dates": [], "required": ["customer_id", "customer_unique_id"]},
}


def read_manifest():
    body = s3.get_object(Bucket=BUCKET, Key=MANIFEST_KEY)["Body"].read()
    manifest = json.loads(body.decode("utf-8"))
    if manifest.get("batch_id") != BATCH_ID:
        raise ValueError("Manifest batch_id mismatch")
    files = manifest.get("files")
    if not isinstance(files, dict):
        raise ValueError("Manifest must include files grouped by table")
    return files


def read_csv_group(filenames):
    paths = [f"s3://{BUCKET}/bronze/{BATCH_ID}/{name}" for name in filenames]
    if not paths:
        raise ValueError("Manifest contains no files for an expected table")
    return spark.read.option("header", "true").option("inferSchema", "false").csv(paths)


def ensure_columns(df, columns):
    for name in columns:
        if name not in df.columns:
            df = df.withColumn(name, F.lit(None).cast(StringType()))
    return df


def parse_timestamp(column_name):
    raw = F.trim(F.col(column_name).cast("string"))
    candidates = [F.to_timestamp(raw, fmt) for fmt in DATE_FORMATS]
    return F.coalesce(*candidates)


def validate_table(df, table_name):
    spec = TABLE_SPEC[table_name]
    required_columns = set(spec["required"] + spec["keys"] + spec["dates"])
    if table_name == "order_items":
        required_columns |= {"price", "freight_value"}
    if table_name == "payments":
        required_columns |= {"payment_value"}
    df = ensure_columns(df, sorted(required_columns))

    reason_parts = []
    for key in spec["keys"]:
        reason_parts.append(
            F.when(F.col(key).isNull() | (F.trim(F.col(key).cast("string")) == ""), F.lit(f"MISSING_{key.upper()}"))
        )
    for required in spec["required"]:
        if required not in spec["keys"]:
            reason_parts.append(
                F.when(F.col(required).isNull() | (F.trim(F.col(required).cast("string")) == ""), F.lit(f"MISSING_{required.upper()}"))
            )

    parsed_dates = {}
    for date_col in spec["dates"]:
        raw = F.trim(F.col(date_col).cast("string"))
        parsed = parse_timestamp(date_col)
        parsed_dates[date_col] = parsed
        # Purchase timestamp is required; other date columns may legitimately be NULL.
        present = F.col(date_col).isNotNull() & (raw != "")
        invalid_date = (present & parsed.isNull())
        if date_col == "order_purchase_timestamp":
            invalid_date = invalid_date | parsed.isNull()
        reason_parts.append(F.when(invalid_date, F.lit(f"UNPARSEABLE_{date_col.upper()}")))

    if table_name == "order_items":
        price = F.col("price").cast("double")
        freight = F.col("freight_value").cast("double")
        reason_parts.extend([
            F.when(price.isNull(), F.lit("INVALID_PRICE")),
            F.when(price < 0, F.lit("NEGATIVE_PRICE")),
            F.when(freight.isNull(), F.lit("INVALID_FREIGHT_VALUE")),
            F.when(freight < 0, F.lit("NEGATIVE_FREIGHT_VALUE")),
        ])
    if table_name == "payments":
        amount = F.col("payment_value").cast("double")
        reason_parts.extend([
            F.when(amount.isNull(), F.lit("INVALID_PAYMENT_VALUE")),
            F.when(amount <= 0, F.lit("NON_POSITIVE_PAYMENT_VALUE")),
        ])

    df = df.withColumn("error_reason", F.concat_ws(",", *reason_parts))
    invalid = df.filter(F.length(F.col("error_reason")) > 0)
    clean = df.filter(F.length(F.col("error_reason")) == 0).drop("error_reason")

    for date_col, parsed in parsed_dates.items():
        clean = clean.withColumn(date_col, parsed)
        invalid = invalid.withColumn(date_col, parsed)
    if table_name == "order_items":
        clean = clean.withColumn("price", F.col("price").cast("double")).withColumn("freight_value", F.col("freight_value").cast("double"))
    if table_name == "payments":
        clean = clean.withColumn("payment_value", F.col("payment_value").cast("double"))
        clean = clean.withColumn("payment_sequential", F.col("payment_sequential").cast("int"))
    if table_name == "order_items":
        clean = clean.withColumn("order_item_id", F.col("order_item_id").cast("int"))
    return clean.dropDuplicates(spec["keys"]), invalid


def full_table_name(table):
    return f"{CATALOG}.{DATABASE}.{table}"


def merge_iceberg(df, table, keys):
    name = full_table_name(table)
    if not spark.catalog.tableExists(name):
        (df.limit(0).writeTo(name)
            .using("iceberg")
            .tableProperty("format-version", "2")
            .partitionedBy("purchase_year", "purchase_month")
            .create())
    df.createOrReplaceTempView("incoming_rows")
    condition = " AND ".join([f"t.`{key}` <=> s.`{key}`" for key in keys])
    spark.sql(f"""
        MERGE INTO {name} t
        USING incoming_rows s
        ON {condition}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    spark.catalog.dropTempView("incoming_rows")


def write_quarantine(df, table_name):
    count = df.count()
    if count:
        path = f"s3://{BUCKET}/quarantine/{table_name}/{BATCH_ID}/"
        df.withColumn("batch_id", F.lit(BATCH_ID)).write.mode("overwrite").parquet(path)
    return count


def add_purchase_partitions(df, timestamp_col):
    return (df
        .withColumn("purchase_year", F.year(F.col(timestamp_col)).cast("int"))
        .withColumn("purchase_month", F.month(F.col(timestamp_col)).cast("int")))


def build_silver(files):
    quarantine_counts = {}
    incoming_counts = {}
    valid_counts = {}
    raw_dfs = {}
    for table_name in ["orders", "order_items", "payments", "customers"]:
        raw = read_csv_group(files.get(table_name, []))
        incoming_counts[table_name] = int(raw.count())
        clean, invalid = validate_table(raw, table_name)
        quarantine_counts[table_name] = write_quarantine(invalid, table_name)
        valid_counts[table_name] = int(clean.count())
        raw_dfs[table_name] = clean

    orders = raw_dfs["orders"]
    orders = add_purchase_partitions(orders, "order_purchase_timestamp")
    merge_iceberg(orders, "silver_orders", ["order_id"])

    order_lookup = spark.table(full_table_name("silver_orders")).select(
        "order_id", "customer_id", "purchase_year", "purchase_month"
    )

    customers = raw_dfs["customers"].drop("purchase_year", "purchase_month")
    customers = customers.join(
        order_lookup.select("customer_id", "purchase_year", "purchase_month"),
        on="customer_id", how="left"
    )
    merge_iceberg(customers, "silver_customers", ["customer_id"])

    items = raw_dfs["order_items"].drop("purchase_year", "purchase_month")
    items = items.join(order_lookup.select("order_id", "purchase_year", "purchase_month"), on="order_id", how="left")
    merge_iceberg(items, "silver_order_items", ["order_id", "order_item_id"])

    payments = raw_dfs["payments"].drop("purchase_year", "purchase_month")
    payments = payments.join(order_lookup.select("order_id", "purchase_year", "purchase_month"), on="order_id", how="left")
    merge_iceberg(payments, "silver_payments", ["order_id", "payment_sequential"])
    return {
        "quarantine_counts": quarantine_counts,
        "incoming_counts": incoming_counts,
        "valid_counts": valid_counts,
    }


def merge_gold():
    orders = spark.table(full_table_name("silver_orders"))
    items = spark.table(full_table_name("silver_order_items"))
    payments = spark.table(full_table_name("silver_payments"))
    customers = spark.table(full_table_name("silver_customers"))

    item_totals = items.groupBy("order_id").agg(
        F.sum(F.col("price") + F.col("freight_value")).alias("expected_total")
    )
    payment_totals = payments.groupBy("order_id").agg(
        F.sum("payment_value").alias("paid_total")
    )

    fact = (orders
        .join(item_totals, "order_id", "left")
        .join(payment_totals, "order_id", "left")
        .join(customers.select("customer_id", "customer_unique_id", "customer_state"), "customer_id", "left")
        .withColumn("expected_total", F.coalesce(F.col("expected_total"), F.lit(0.0)))
        .withColumn("paid_total", F.coalesce(F.col("paid_total"), F.lit(0.0)))
        .withColumn("reconciliation_status",
            F.when(F.col("paid_total") == 0, F.lit("UNPAID_PENDING"))
             .when(F.abs(F.col("expected_total") - F.col("paid_total")) <= F.lit(0.01), F.lit("MATCHED"))
             .otherwise(F.lit("AMOUNT_MISMATCH")))
        .withColumn("is_late_delivery",
            F.when(F.col("order_delivered_customer_date").isNull() | F.col("order_estimated_delivery_date").isNull(), F.lit(None).cast("boolean"))
             .otherwise(F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date")))
        .withColumn("delivery_delay_days",
            F.when(F.col("order_delivered_customer_date").isNull() | F.col("order_estimated_delivery_date").isNull(), F.lit(None).cast("int"))
             .otherwise(F.datediff(F.col("order_delivered_customer_date"), F.col("order_estimated_delivery_date"))))
    )

    orphan_payments = payment_totals.join(orders.select("order_id"), "order_id", "left_anti")
    orphan = (orphan_payments
        .withColumn("customer_id", F.lit(None).cast("string"))
        .withColumn("order_status", F.lit(None).cast("string"))
        .withColumn("order_purchase_timestamp", F.lit(None).cast("timestamp"))
        .withColumn("order_approved_at", F.lit(None).cast("timestamp"))
        .withColumn("order_delivered_carrier_date", F.lit(None).cast("timestamp"))
        .withColumn("order_delivered_customer_date", F.lit(None).cast("timestamp"))
        .withColumn("order_estimated_delivery_date", F.lit(None).cast("timestamp"))
        .withColumn("customer_unique_id", F.lit(None).cast("string"))
        .withColumn("customer_state", F.lit(None).cast("string"))
        .withColumn("expected_total", F.lit(0.0).cast("double"))
        .withColumn("reconciliation_status", F.lit("ORPHAN_PAYMENT"))
        .withColumn("is_late_delivery", F.lit(None).cast("boolean"))
        .withColumn("delivery_delay_days", F.lit(None).cast("int"))
        .withColumn("purchase_year", F.lit(None).cast("int"))
        .withColumn("purchase_month", F.lit(None).cast("int"))
    )
    fact_columns = [
        "order_id", "customer_id", "order_status", "order_purchase_timestamp",
        "order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date",
        "order_estimated_delivery_date", "customer_unique_id", "customer_state",
        "expected_total", "paid_total", "reconciliation_status", "is_late_delivery",
        "delivery_delay_days", "purchase_year", "purchase_month"
    ]
    fact = fact.select(*fact_columns)
    orphan = orphan.select(*fact_columns)
    fact = fact.unionByName(orphan)
    merge_iceberg(fact, "fact_order_reconciliation", ["order_id"])

    kpi_source = fact.filter(F.col("reconciliation_status") != "ORPHAN_PAYMENT")
    kpi = (kpi_source.groupBy("purchase_year", "purchase_month", "customer_state")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("expected_total").alias("total_expected_total"),
            F.sum("paid_total").alias("total_paid_total"),
            F.countDistinct("customer_unique_id").alias("unique_customers"),
            F.sum(F.when(F.col("reconciliation_status") == "AMOUNT_MISMATCH", 1).otherwise(0)).alias("mismatch_orders"),
            F.sum(F.when(F.col("is_late_delivery").isNotNull(), 1).otherwise(0)).alias("delivered_orders"),
            F.sum(F.when(F.col("is_late_delivery") == True, 1).otherwise(0)).alias("late_orders"),
        )
        .withColumn("mismatch_rate_pct", F.when(F.col("total_orders") > 0, F.col("mismatch_orders") / F.col("total_orders") * 100).otherwise(0.0))
        .withColumn("late_delivery_rate_pct", F.when(F.col("delivered_orders") > 0, F.col("late_orders") / F.col("delivered_orders") * 100).otherwise(0.0))
    )
    merge_iceberg(kpi, "agg_state_monthly_kpis", ["purchase_year", "purchase_month", "customer_state"])
    return fact


def update_batch_status(status, metrics=None, error=None):
    values = {":status": status, ":now": int(time.time())}
    update = "SET job_status = :status, updated_at = :now"
    if metrics is not None:
        values[":metrics"] = json.dumps(metrics)
        update += ", metrics_json = :metrics"
    if error is not None:
        values[":error"] = str(error)[:1000]
        update += ", last_error = :error"
    ddb.update_item(
        Key={"batch_id": BATCH_ID, "file_key": "__CONTROL__"},
        UpdateExpression=update,
        ExpressionAttributeValues=values,
    )


def main():
    try:
        files = read_manifest()
        silver_metrics = build_silver(files)
        fact = merge_gold()
        status_rows = {row["reconciliation_status"]: row["count"] for row in fact.groupBy("reconciliation_status").count().collect()}
        quarantine_counts = silver_metrics["quarantine_counts"]
        metrics = {
            "batch_id": BATCH_ID,
            "rows_ingested_by_table": silver_metrics["incoming_counts"],
            "valid_rows_by_table": silver_metrics["valid_counts"],
            "quarantined_rows": int(sum(quarantine_counts.values())),
            "quarantine_by_table": {k: int(v) for k, v in quarantine_counts.items()},
            "gold_rows": int(fact.count()),
            "status_counts": {k: int(v) for k, v in status_rows.items()},
            "duration_seconds": round(time.time() - started, 2),
        }
        print(json.dumps({"event": "chronosledger_batch_complete", **metrics}))
        update_batch_status("SUCCEEDED", metrics=metrics)
    except Exception as exc:
        update_batch_status("FAILED", error=traceback.format_exc())
        raise


if __name__ == "__main__":
    main()
