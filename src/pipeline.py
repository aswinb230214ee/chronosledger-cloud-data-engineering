from pathlib import Path
import json
import pandas as pd

TABLE_FILES = {
    "orders": ["orders.csv", "orders_invalid.csv"],
    "order_items": ["order_items.csv", "order_items_invalid.csv"],
    "payments": ["payments.csv"],
    "customers": ["customers.csv"],
}
KEYS = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "payments": ["order_id", "payment_sequential"],
    "customers": ["customer_id"],
}
DATE_COLUMNS = {
    "orders": ["order_purchase_timestamp", "order_approved_at",
               "order_delivered_carrier_date", "order_delivered_customer_date",
               "order_estimated_delivery_date"],
    "order_items": ["shipping_limit_date"],
    "payments": [],
    "customers": [],
}

def _read_batch(batch_dir: Path, table: str) -> pd.DataFrame:
    frames = []
    for filename in TABLE_FILES[table]:
        path = batch_dir / filename
        if path.exists():
            frames.append(pd.read_csv(path))
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def _validate(df: pd.DataFrame, table: str):
    if df.empty:
        return (
            df.copy(),
            pd.DataFrame(columns=list(df.columns) + ["error_reason"])
        )

    work = df.copy()

    reasons = pd.Series(
        "",
        index=work.index,
        dtype="object"
    )

    # 1. Validate primary keys
    for key in KEYS[table]:

        if key not in work.columns:
            reasons += f"MISSING_COLUMN_{key};"

        else:
            bad = (
                work[key].isna() |
                (work[key].astype(str).str.strip() == "")
            )

            reasons.loc[bad] += f"MISSING_{key.upper()};"

    # 2. Validate item prices and freight
    if table == "order_items":

        for col in ("price", "freight_value"):

            if col in work.columns:

                values = pd.to_numeric(
                    work[col],
                    errors="coerce"
                )

                reasons.loc[values.isna()] += (
                    f"INVALID_{col.upper()};"
                )

                reasons.loc[values < 0] += (
                    f"NEGATIVE_{col.upper()};"
                )

    # 3. Validate payment values
    elif table == "payments":

        if "payment_value" in work.columns:

            values = pd.to_numeric(
                work["payment_value"],
                errors="coerce"
            )

            reasons.loc[values.isna()] += (
                "INVALID_PAYMENT_VALUE;"
            )

            reasons.loc[values <= 0] += (
                "NON_POSITIVE_PAYMENT_VALUE;"
            )

    # 4. Validate dates using mixed-format parsing
    for col in DATE_COLUMNS[table]:

        if col in work.columns:

            raw = work[col]

            present = (
                raw.notna() &
                (raw.astype(str).str.strip() != "")
            )

            parsed = pd.to_datetime(
                raw,
                errors="coerce",
                utc=True,
                format="mixed"
            )

            reasons.loc[present & parsed.isna()] += (
                f"UNPARSEABLE_{col.upper()};"
            )

            work[col] = parsed

    # 5. Separate valid and invalid records
    invalid = reasons != ""

    quarantine = work.loc[invalid].copy()

    quarantine["error_reason"] = (
        reasons.loc[invalid].str.rstrip(";")
    )

    clean = work.loc[~invalid].copy()

    # 6. Convert financial columns to numeric types
    for col in ("price", "freight_value", "payment_value"):

        if col in clean.columns:

            clean[col] = pd.to_numeric(
                clean[col],
                errors="coerce"
            )

    return clean, quarantine


def _read_existing(path: Path):
    if path.exists():
        return pd.read_parquet(path)
    return pd.DataFrame()

def _write_table(df: pd.DataFrame, base: Path, partition_cols=None):
    if base.exists():
        import shutil
        shutil.rmtree(base)
    base.mkdir(parents=True, exist_ok=True)
    if df.empty:
        df.to_parquet(base / "part-00000.parquet", index=False)
    elif partition_cols:
        df.to_parquet(base, index=False, partition_cols=partition_cols)
    else:
        df.to_parquet(base / "part-00000.parquet", index=False)

def _load_table(base: Path):
    if not base.exists():
        return pd.DataFrame()
    try:
        return pd.read_parquet(base)
    except Exception:
        return pd.DataFrame()

def _merge_silver(existing, incoming, table):
    key = KEYS[table]
    if existing.empty:
        combined = incoming.copy()
    elif incoming.empty:
        combined = existing.copy()
    else:
        combined = pd.concat([existing, incoming], ignore_index=True, sort=False)
    if not combined.empty:
        combined = combined.drop_duplicates(subset=key, keep="last")
    return combined


def build_gold(output_dir: Path):
    silver = output_dir / "silver"

    orders = _load_table(silver / "orders")
    items = _load_table(silver / "order_items")
    payments = _load_table(silver / "payments")
    customers = _load_table(silver / "customers")

    if orders.empty:
        raise ValueError(
            "No valid orders are available. Process Batch 1 first."
        )

    # -------------------------------------------------
    # 1. Identify valid order IDs
    # -------------------------------------------------

    order_ids = set(orders["order_id"].dropna().astype(str))

    # -------------------------------------------------
    # 2. Aggregate order items
    # -------------------------------------------------

    item_totals = pd.DataFrame(
        columns=["order_id", "expected_total"]
    )

    if not items.empty:

        items["price"] = pd.to_numeric(
            items["price"], errors="coerce"
        ).fillna(0)

        items["freight_value"] = pd.to_numeric(
            items["freight_value"], errors="coerce"
        ).fillna(0)

        item_totals = (
            items.assign(
                line_total=items["price"] + items["freight_value"]
            )
            .groupby("order_id", as_index=False)["line_total"]
            .sum()
            .rename(columns={"line_total": "expected_total"})
        )

    # -------------------------------------------------
    # 3. Aggregate payments
    # -------------------------------------------------

    payment_totals = pd.DataFrame(
        columns=["order_id", "paid_total"]
    )

    if not payments.empty:

        payments["payment_value"] = pd.to_numeric(
            payments["payment_value"],
            errors="coerce"
        ).fillna(0)

        payment_totals = (
            payments.groupby("order_id", as_index=False)["payment_value"]
            .sum()
            .rename(columns={"payment_value": "paid_total"})
        )

    # -------------------------------------------------
    # 4. Join aggregated data with orders
    # -------------------------------------------------

    fact = orders.copy()

    fact = fact.merge(
        item_totals,
        on="order_id",
        how="left"
    )

    fact = fact.merge(
        payment_totals,
        on="order_id",
        how="left"
    )

    fact["expected_total"] = (
        fact["expected_total"].fillna(0.0)
    )

    fact["paid_total"] = (
        fact["paid_total"].fillna(0.0)
    )

    # -------------------------------------------------
    # 5. Join customer information
    # -------------------------------------------------

    if (
        not customers.empty
        and "customer_id" in customers.columns
        and "customer_unique_id" in customers.columns
    ):

        fact = fact.merge(
            customers[
                [
                    "customer_id",
                    "customer_unique_id",
                    "customer_state"
                ]
            ],
            on="customer_id",
            how="left"
        )

    else:
        fact["customer_unique_id"] = None
        fact["customer_state"] = None

    # -------------------------------------------------
    # 6. Identify orphan payments
    # -------------------------------------------------

    orphan_ids = (
        set(payment_totals["order_id"].dropna().astype(str))
        - order_ids
    )

    if orphan_ids:

        orphan_rows = payment_totals[
            payment_totals["order_id"].astype(str).isin(orphan_ids)
        ].copy()

        orphan_rows["expected_total"] = 0.0

        # Add missing order/customer attributes as NULL.
        for col in fact.columns:

            if col not in orphan_rows.columns:
                orphan_rows[col] = pd.NA

        # Match the fact-table schema.
        orphan_for_fact = orphan_rows.reindex(
            columns=fact.columns
        )

        # Avoid concatenating entirely NULL columns.
        orphan_for_fact = orphan_for_fact.dropna(
            axis=1,
            how="all"
        )

        fact = pd.concat(
            [fact, orphan_for_fact],
            ignore_index=True,
            sort=False
        )

    # -------------------------------------------------
    # 7. Reconciliation classification
    # -------------------------------------------------

    def classify(row):

        order_id = str(row["order_id"])

        if order_id not in order_ids:
            return "ORPHAN_PAYMENT"

        if row["paid_total"] == 0:
            return "UNPAID_PENDING"

        if abs(
            row["expected_total"] - row["paid_total"]
        ) <= 0.01:
            return "MATCHED"

        return "AMOUNT_MISMATCH"

    fact["reconciliation_status"] = fact.apply(
        classify,
        axis=1
    )

    # -------------------------------------------------
    # 8. Calculate delivery SLA
    # -------------------------------------------------

    delivered = pd.to_datetime(
        fact["order_delivered_customer_date"],
        errors="coerce",
        utc=True
    )

    estimated = pd.to_datetime(
        fact["order_estimated_delivery_date"],
        errors="coerce",
        utc=True
    )

    has_delivery = delivered.notna()

    fact["is_late_delivery"] = pd.Series(
        pd.NA,
        index=fact.index,
        dtype="boolean"
    )

    fact.loc[has_delivery, "is_late_delivery"] = (
        delivered.loc[has_delivery]
        > estimated.loc[has_delivery]
    ).to_numpy()

    delay = (
        delivered - estimated
    ).dt.total_seconds() / 86400

    fact["delivery_delay_days"] = delay.where(
        has_delivery
    )

    # -------------------------------------------------
    # 9. Extract purchase year and month
    # -------------------------------------------------

    purchase = pd.to_datetime(
        fact["order_purchase_timestamp"],
        errors="coerce",
        utc=True
    )

    fact["purchase_year"] = (
        purchase.dt.year.astype("Int64")
    )

    fact["purchase_month"] = (
        purchase.dt.month.astype("Int64")
    )

    # -------------------------------------------------
    # 10. Generate monthly state-wise KPIs
    # -------------------------------------------------

    # Exclude orphan payments: they are not actual orders.
    kpi_fact = fact[
        fact["order_id"].astype(str).isin(order_ids)
    ].copy()

    kpi_fact["_is_delivered"] = (
        kpi_fact["is_late_delivery"]
        .notna()
        .astype("int64")
    )

    kpi_fact["_is_late"] = (
        kpi_fact["is_late_delivery"]
        .fillna(False)
        .astype("int64")
    )

    kpi_fact["_is_mismatch"] = (
        kpi_fact["reconciliation_status"]
        .eq("AMOUNT_MISMATCH")
        .astype("int64")
    )

    grouped = kpi_fact.groupby(
        [
            "purchase_year",
            "purchase_month",
            "customer_state"
        ],
        dropna=False
    )

    kpi = grouped.agg(
        total_orders=("order_id", "nunique"),
        total_expected_total=("expected_total", "sum"),
        total_paid_total=("paid_total", "sum"),
        unique_customers=("customer_unique_id", "nunique"),
        mismatch_orders=("_is_mismatch", "sum"),
        delivered_orders=("_is_delivered", "sum"),
        late_orders=("_is_late", "sum")
    ).reset_index()

    total_orders = kpi["total_orders"].astype("float64")

    delivered_orders = (
        kpi["delivered_orders"].astype("float64")
    )

    kpi["mismatch_rate_pct"] = (
        kpi["mismatch_orders"]
        .astype("float64")
        .div(total_orders.where(total_orders != 0))
        .mul(100)
        .fillna(0.0)
    )

    kpi["late_delivery_rate_pct"] = (
        kpi["late_orders"]
        .astype("float64")
        .div(delivered_orders.where(delivered_orders != 0))
        .mul(100)
        .fillna(0.0)
    )

    # -------------------------------------------------
    # 11. Payment-method breakdown
    # -------------------------------------------------

    if payments.empty:

        payment_breakdown = pd.DataFrame(
            columns=[
                "payment_type",
                "transaction_count",
                "total_payment_value"
            ]
        )

    else:

        payment_breakdown = (
            payments.groupby(
                "payment_type",
                dropna=False
            )
            .agg(
                transaction_count=(
                    "payment_sequential", "count"
                ),
                total_payment_value=(
                    "payment_value", "sum"
                )
            )
            .reset_index()
        )

    # -------------------------------------------------
    # 12. Write gold tables
    # -------------------------------------------------

    gold = output_dir / "gold"

    _write_table(
        fact,
        gold / "fact_order_reconciliation",
        ["purchase_year", "purchase_month"]
    )

    _write_table(
        kpi,
        gold / "agg_state_monthly_kpis",
        ["purchase_year", "purchase_month"]
    )

    _write_table(
        payment_breakdown,
        gold / "payment_method_breakdown"
    )

    return fact, kpi, payment_breakdown


def run_batch(batch_dir: Path, output_dir: Path):
    output_dir.mkdir(parents=True, exist_ok=True)
    metrics = {"batch": batch_dir.name, "tables": {}, "quarantined_rows": 0}
    for table in TABLE_FILES:
        raw = _read_batch(batch_dir, table)
        clean, quarantine = _validate(raw, table)
        silver_path = output_dir / "silver" / table
        existing = _load_table(silver_path)
        merged = _merge_silver(existing, clean, table)
        _write_table(merged, silver_path)
        metrics["tables"][table] = {
            "incoming_rows": int(len(raw)),
            "valid_incoming_rows": int(len(clean)),
            "silver_rows_after_dedup": int(len(merged)),
        }
        metrics["quarantined_rows"] += int(len(quarantine))
        if not quarantine.empty:
            qpath = output_dir / "quarantine" / table
            qpath.mkdir(parents=True, exist_ok=True)
            # Append a uniquely named batch file for auditability.
            quarantine.to_parquet(qpath / f"{batch_dir.name}.parquet", index=False)

    fact, kpi, payment_breakdown = build_gold(output_dir)
    metrics["gold_rows"] = int(len(fact))
    metrics["status_counts"] = {
        str(k): int(v) for k, v in fact["reconciliation_status"].value_counts(dropna=False).items()
    }
    metrics["expected_total_sum"] = round(float(fact["expected_total"].sum()), 2)
    metrics["paid_total_sum"] = round(float(fact["paid_total"].sum()), 2)
    reports = output_dir / "reports"
    reports.mkdir(parents=True, exist_ok=True)
    with (reports / f"{batch_dir.name}_metrics.json").open("w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2, default=str)
    return metrics
