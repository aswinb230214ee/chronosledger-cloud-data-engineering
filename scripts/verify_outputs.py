
from pathlib import Path
import pyarrow.dataset as ds

# Read the payment table without Hive partition inference.
payments_path = Path("output/silver/payments")

payments_dataset = ds.dataset(
    payments_path,
    format="parquet",
    partitioning=None
)

# Read the partitioned gold table without reconstructing
# purchase_year and purchase_month from directory names.
fact_path = Path("output/gold/fact_order_reconciliation")

fact_dataset = ds.dataset(
    fact_path,
    format="parquet",
    partitioning=None
)

# Read only the columns needed for verification.
fact_table = fact_dataset.to_table(
    columns=[
        "expected_total",
        "paid_total",
        "reconciliation_status"
    ]
)

fact = fact_table.to_pandas()

print("=" * 45)
print("CHRONOSLEDGER OUTPUT VERIFICATION")
print("=" * 45)

print("Silver payments:", payments_dataset.count_rows())
print("Gold rows:", fact_dataset.count_rows())

print("\nReconciliation statuses:")
print(fact["reconciliation_status"].value_counts().to_string())

print("\nExpected total:", round(fact["expected_total"].sum(), 2))
print("Paid total:", round(fact["paid_total"].sum(), 2))

print("=" * 45)
