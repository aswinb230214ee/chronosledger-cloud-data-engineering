
from pathlib import Path
import sys

import pandas as pd
import pyarrow.dataset as ds

# Ensure project root is available to Python.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.pipeline import run_batch, _validate


def write_csv(df, folder, filename):
    folder.mkdir(parents=True, exist_ok=True)
    df.to_csv(folder / filename, index=False)


def create_batch_1(folder):

    orders = pd.DataFrame([
        {
            "order_id": "A",
            "customer_id": "CA",
            "order_status": "delivered",
            "order_purchase_timestamp": "2018-01-01 10:00:00",
            "order_approved_at": "2018-01-01 11:00:00",
            "order_delivered_carrier_date": "2018-01-04",
            "order_delivered_customer_date": "2018-01-05",
            "order_estimated_delivery_date": "2018-01-03",
        },
        {
            "order_id": "B",
            "customer_id": "CB",
            "order_status": "processing",
            "order_purchase_timestamp": "2018-01-02 10:00:00",
            "order_approved_at": "2018-01-02 11:00:00",
            "order_delivered_carrier_date": None,
            "order_delivered_customer_date": None,
            "order_estimated_delivery_date": "2018-01-04",
        },
        {
            "order_id": "C",
            "customer_id": "CA",
            "order_status": "delivered",
            "order_purchase_timestamp": "2018-01-03 10:00:00",
            "order_approved_at": "2018-01-03 11:00:00",
            "order_delivered_carrier_date": "2018-01-03 12:00:00",
            "order_delivered_customer_date": "2018-01-04",
            "order_estimated_delivery_date": "2018-01-05",
        },
    ])

    items = pd.DataFrame([
        {
            "order_id": "A", "order_item_id": 1,
            "product_id": "PA", "seller_id": "SA",
            "shipping_limit_date": "2018-01-02",
            "price": 10.0, "freight_value": 2.0
        },
        {
            "order_id": "B", "order_item_id": 1,
            "product_id": "PB1", "seller_id": "SB",
            "shipping_limit_date": "2018-01-03",
            "price": 10.0, "freight_value": 1.0
        },
        {
            "order_id": "B", "order_item_id": 2,
            "product_id": "PB2", "seller_id": "SB",
            "shipping_limit_date": "2018-01-03",
            "price": 10.0, "freight_value": 1.0
        },
        {
            "order_id": "C", "order_item_id": 1,
            "product_id": "PC", "seller_id": "SC",
            "shipping_limit_date": "2018-01-04",
            "price": 30.0, "freight_value": 3.0
        },
    ])

    payments = pd.DataFrame([
        {
            "order_id": "B", "payment_sequential": 1,
            "payment_type": "credit_card",
            "payment_installments": 1, "payment_value": 11.0
        },
        {
            "order_id": "B", "payment_sequential": 2,
            "payment_type": "credit_card",
            "payment_installments": 1, "payment_value": 11.0
        },
        {
            "order_id": "C", "payment_sequential": 1,
            "payment_type": "boleto",
            "payment_installments": 1, "payment_value": 10.0
        },
    ])

    customers = pd.DataFrame([
        {
            "customer_id": "CA",
            "customer_unique_id": "U1",
            "customer_city": "city_a",
            "customer_state": "SP"
        },
        {
            "customer_id": "CB",
            "customer_unique_id": "U2",
            "customer_city": "city_b",
            "customer_state": "RJ"
        },
    ])

    write_csv(orders, folder, "orders.csv")
    write_csv(items, folder, "order_items.csv")
    write_csv(payments, folder, "payments.csv")
    write_csv(customers, folder, "customers.csv")


def create_batch_2(folder):

    payments = pd.DataFrame([
        # Delayed payment for order A
        {
            "order_id": "A", "payment_sequential": 1,
            "payment_type": "credit_card",
            "payment_installments": 1, "payment_value": 12.0
        },

        # Replayed payment for order B
        {
            "order_id": "B", "payment_sequential": 1,
            "payment_type": "credit_card",
            "payment_installments": 1, "payment_value": 11.0
        },

        # Synthetic orphan
        {
            "order_id": "ORPHAN_X", "payment_sequential": 1,
            "payment_type": "credit_card",
            "payment_installments": 1, "payment_value": 5.0
        },

        # Invalid: missing order ID
        {
            "order_id": None, "payment_sequential": 1,
            "payment_type": "credit_card",
            "payment_installments": 1, "payment_value": 7.0
        },

        # Invalid: negative payment
        {
            "order_id": "BAD_NEGATIVE", "payment_sequential": 1,
            "payment_type": "credit_card",
            "payment_installments": 1, "payment_value": -2.0
        },
    ])

    write_csv(payments, folder, "payments.csv")


def read_fact(output):

    path = output / "gold" / "fact_order_reconciliation"

    dataset = ds.dataset(
        str(path),
        format="parquet",
        partitioning=None
    )

    return dataset.to_table().to_pydict()


def test_invalid_records_are_quarantined():

    payments = pd.DataFrame([
        {
            "order_id": "GOOD", "payment_sequential": 1,
            "payment_value": 10, "payment_type": "card"
        },
        {
            "order_id": None, "payment_sequential": 1,
            "payment_value": 10, "payment_type": "card"
        },
        {
            "order_id": "BAD", "payment_sequential": 1,
            "payment_value": -1, "payment_type": "card"
        },
    ])

    clean, quarantine = _validate(payments, "payments")

    assert len(clean) == 1
    assert len(quarantine) == 2
    assert quarantine["error_reason"].notna().all()


def test_batch_transition_and_orphan_handling(tmp_path):

    batch1 = tmp_path / "batch_1"
    batch2 = tmp_path / "batch_2"
    output = tmp_path / "output"

    create_batch_1(batch1)
    create_batch_2(batch2)

    # ---------------------------
    # PROCESS BATCH 1
    # ---------------------------

    first = run_batch(batch1, output)

    # Debugging output: correctly placed inside the function.
    print("\nDEBUG: FIRST BATCH STATUS COUNTS")
    print(first["status_counts"])

    print("\nDEBUG: ORDER RECONCILIATION RECORDS")

    debug_path = output / "gold" / "fact_order_reconciliation"

    debug_data = ds.dataset(
        str(debug_path),
        format="parquet",
        partitioning=None
    )

    debug_table = debug_data.to_table(
        columns=[
            "order_id",
            "order_status",
            "expected_total",
            "paid_total",
            "reconciliation_status"
        ]
    )

    print(debug_table.to_pandas().to_string(index=False))

    # Expected initial status.
    assert first["status_counts"] == {
        "UNPAID_PENDING": 1,
        "MATCHED": 1,
        "AMOUNT_MISMATCH": 1
    }

    # ---------------------------
    # PROCESS BATCH 2
    # ---------------------------

    second = run_batch(batch2, output)

    assert second["status_counts"] == {
        "MATCHED": 2,
        "AMOUNT_MISMATCH": 1,
        "ORPHAN_PAYMENT": 1
    }

    assert second["gold_rows"] == 4
    assert second["quarantined_rows"] == 2

    fact = read_fact(output)

    positions = {
        order_id: index
        for index, order_id in enumerate(fact["order_id"])
    }

    # Order B: multiple items and payments.
    b = positions["B"]

    assert fact["expected_total"][b] == 22.0
    assert fact["paid_total"][b] == 22.0
    assert fact["reconciliation_status"][b] == "MATCHED"

    # Order A: delayed payment should resolve it.
    a = positions["A"]

    assert fact["reconciliation_status"][a] == "MATCHED"

    # Synthetic orphan payment.
    orphan = positions["ORPHAN_X"]

    assert fact["reconciliation_status"][orphan] == "ORPHAN_PAYMENT"
    assert fact["expected_total"][orphan] == 0.0

    # Delivery SLA checks.
    assert fact["is_late_delivery"][a] is True

    assert abs(
        fact["delivery_delay_days"][a] - 2.0
    ) < 0.001

    # Missing delivery date should result in NULL SLA fields.
    assert fact["is_late_delivery"][b] is None
    assert fact["delivery_delay_days"][b] is None


def test_replaying_batch_2_is_idempotent(tmp_path):

    batch1 = tmp_path / "batch_1"
    batch2 = tmp_path / "batch_2"
    output = tmp_path / "output"

    create_batch_1(batch1)
    create_batch_2(batch2)

    run_batch(batch1, output)

    first = run_batch(batch2, output)
    second = run_batch(batch2, output)

    for key in [
        "gold_rows",
        "status_counts",
        "expected_total_sum",
        "paid_total_sum"
    ]:
        assert first[key] == second[key]

    # Three original valid payments plus two new unique payments.
    assert first["tables"]["payments"]["silver_rows_after_dedup"] == 5
    assert second["tables"]["payments"]["silver_rows_after_dedup"] == 5

    payments = pd.read_parquet(output / "silver" / "payments")

    assert len(payments) == 5

    assert not payments.duplicated(
        subset=["order_id", "payment_sequential"]
    ).any()
