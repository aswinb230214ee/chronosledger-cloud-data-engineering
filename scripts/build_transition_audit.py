
from pathlib import Path
import sys
import json

import pandas as pd
import pyarrow.dataset as ds

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.pipeline import _validate

OUTPUT = ROOT / "output"
BATCH1 = ROOT / "data" / "batches" / "batch_1"


def read_parquet_folder(path):
    dataset = ds.dataset(
        str(path),
        format="parquet",
        partitioning=None
    )
    return dataset.to_table().to_pandas()


def calculate_status(orders, items, payments):
    item_totals = (
        items.assign(
            line_total=(
                pd.to_numeric(items["price"]) +
                pd.to_numeric(items["freight_value"])
            )
        )
        .groupby("order_id")["line_total"]
        .sum()
        .rename("expected_total")
    )

    payment_totals = (
        payments.assign(
            payment_value=pd.to_numeric(payments["payment_value"])
        )
        .groupby("order_id")["payment_value"]
        .sum()
        .rename("paid_total")
    )

    result = orders[["order_id"]].copy()

    result = result.join(item_totals, on="order_id")
    result = result.join(payment_totals, on="order_id")

    result["expected_total"] = result["expected_total"].fillna(0)
    result["paid_total"] = result["paid_total"].fillna(0)

    def classify(row):
        if row["paid_total"] == 0:
            return "UNPAID_PENDING"

        if abs(row["expected_total"] - row["paid_total"]) <= 0.01:
            return "MATCHED"

        return "AMOUNT_MISMATCH"

    result["reconciliation_status"] = result.apply(
        classify, axis=1
    )

    return result


def main():
    silver = OUTPUT / "silver"

    orders = read_parquet_folder(silver / "orders")
    items = read_parquet_folder(silver / "order_items")
    final_payments = read_parquet_folder(silver / "payments")

    # Recreate the valid Batch 1 payment state.
    initial_payments = pd.read_csv(BATCH1 / "payments.csv")

    initial_payments, quarantine = _validate(
        initial_payments,
        "payments"
    )

    initial_payments = initial_payments.drop_duplicates(
        subset=["order_id", "payment_sequential"]
    )

    # Build status snapshots.
    before = calculate_status(
        orders, items, initial_payments
    )

    after = calculate_status(
        orders, items, final_payments
    )

    before = before.rename(columns={
        "reconciliation_status": "status_before",
        "paid_total": "paid_before"
    })

    after = after.rename(columns={
        "reconciliation_status": "status_after",
        "paid_total": "paid_after"
    })

    comparison = before.merge(
        after[
            ["order_id", "status_after", "paid_after"]
        ],
        on="order_id",
        how="inner"
    )

    comparison["status_changed"] = (
        comparison["status_before"] !=
        comparison["status_after"]
    )

    transitions = comparison[
        comparison["status_changed"]
    ].copy()

    transitions["transition"] = (
        transitions["status_before"] +
        " -> " +
        transitions["status_after"]
    )

    pending_resolved = comparison[
        (comparison["status_before"] == "UNPAID_PENDING") &
        (comparison["status_after"].isin([
            "MATCHED",
            "AMOUNT_MISMATCH"
        ]))
    ]

    reports = OUTPUT / "reports"
    reports.mkdir(parents=True, exist_ok=True)

    comparison.to_csv(
        reports / "order_status_comparison.csv",
        index=False
    )

    transitions.to_csv(
        reports / "order_status_transitions.csv",
        index=False
    )

    summary = {
        "orders_compared": int(len(comparison)),
        "orders_changed": int(len(transitions)),
        "pending_before": int(
            (comparison["status_before"] == "UNPAID_PENDING").sum()
        ),
        "pending_after": int(
            (comparison["status_after"] == "UNPAID_PENDING").sum()
        ),
        "pending_resolved": int(len(pending_resolved)),
        "transition_breakdown": {
            str(k): int(v)
            for k, v in transitions["transition"].value_counts().items()
        }
    }

    with open(
        reports / "transition_summary.json",
        "w",
        encoding="utf-8"
    ) as file:
        json.dump(summary, file, indent=4)

    print(json.dumps(summary, indent=4))
    print("\nTransition audit generated successfully.")


if __name__ == "__main__":
    main()
