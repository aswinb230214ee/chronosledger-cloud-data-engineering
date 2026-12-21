import argparse
from pathlib import Path
import pandas as pd

FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "customers": "olist_customers_dataset.csv",
}
SEED = 42

def read_inputs(input_dir: Path):
    data = {}
    for key, filename in FILES.items():
        path = input_dir / filename
        if not path.exists():
            raise FileNotFoundError(f"Missing required dataset file: {path}")
        data[key] = pd.read_csv(path)
    return data

def write_csv(df, path: Path, columns=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    if columns is not None:
        df = df.reindex(columns=columns)
    df.to_csv(path, index=False)

def main():
    parser = argparse.ArgumentParser(description="Create deterministic ChronosLedger demo batches.")
    parser.add_argument("--input-dir", default="data/raw")
    parser.add_argument("--output-dir", default="data/batches")
    args = parser.parse_args()

    source = read_inputs(Path(args.input_dir))
    out = Path(args.output_dir)
    b1, b2 = out / "batch_1", out / "batch_2"
    for folder in (b1, b2):
        folder.mkdir(parents=True, exist_ok=True)

    payments = source["payments"].sample(frac=1, random_state=SEED).reset_index(drop=True)
    split_at = int(len(payments) * 0.90)
    early = payments.iloc[:split_at].copy()
    delayed = payments.iloc[split_at:].copy()

    # Replay 5% of the early payment rows in Batch 2. Natural-key deduplication
    # must ensure this replay does not change totals.
    replay_count = max(1, round(len(early) * 0.05)) if len(early) else 0
    replay = early.sample(n=replay_count, random_state=SEED) if replay_count else early.copy()

    # Approximately 1% synthetic orphan payments, based on payment row count.
    orphan_count = max(1, round(len(payments) * 0.01)) if len(payments) else 0
    orphan_rows = []
    for i in range(orphan_count):
        orphan_rows.append({
            "order_id": f"ORPHAN_CHRONOS_{i:06d}",
            "payment_sequential": 1,
            "payment_type": "credit_card",
            "payment_installments": 1,
            "payment_value": 25.0 + i,
        })
    orphans = pd.DataFrame(orphan_rows, columns=payments.columns)

    # Inject approximately 2% invalid rows across all source rows, with at
    # least one example of each required failure type.
    total_source_rows = sum(len(frame) for frame in source.values())
    invalid_count = max(4, round(total_source_rows * 0.02))
    invalid_payment_count = max(2, invalid_count - 2)
    invalid_payment_rows = []
    for i in range(invalid_payment_count):
        if i % 2 == 0:
            invalid_payment_rows.append({
                "order_id": None, "payment_sequential": 900000 + i,
                "payment_type": "credit_card", "payment_installments": 1,
                "payment_value": 10.0
            })
        else:
            invalid_payment_rows.append({
                "order_id": f"INVALID_PAYMENT_{i}", "payment_sequential": 900000 + i,
                "payment_type": "credit_card", "payment_installments": 1,
                "payment_value": -5.0
            })
    invalid_payments = pd.DataFrame(invalid_payment_rows, columns=payments.columns)
    invalid_items = pd.DataFrame([{
        "order_id": "INVALID_NEGATIVE_PRICE", "order_item_id": 1, "product_id": "bad-product",
        "seller_id": "bad-seller", "shipping_limit_date": "not-a-date",
        "price": -10.0, "freight_value": 2.0
    }], columns=source["order_items"].columns)
    invalid_orders = pd.DataFrame([{
        "order_id": None, "customer_id": "bad-customer", "order_status": "processing",
        "order_purchase_timestamp": "not-a-date", "order_approved_at": None,
        "order_delivered_carrier_date": None, "order_delivered_customer_date": None,
        "order_estimated_delivery_date": None
    }], columns=source["orders"].columns)

    for key in ("orders", "order_items", "customers"):
        write_csv(source[key], b1 / f"{key}.csv")
    write_csv(early, b1 / "payments.csv")

    # Empty-but-headered files make the batch manifest shape consistent.
    write_csv(source["orders"].iloc[0:0], b2 / "orders.csv")
    write_csv(source["order_items"].iloc[0:0], b2 / "order_items.csv")
    write_csv(source["customers"].iloc[0:0], b2 / "customers.csv")
    batch2_payments = pd.concat([delayed, replay, orphans, invalid_payments], ignore_index=True)
    write_csv(batch2_payments, b2 / "payments.csv")
    write_csv(invalid_items, b2 / "order_items_invalid.csv")
    write_csv(invalid_orders, b2 / "orders_invalid.csv")

    print("Batch generation complete.")
    print(f"Batch 1: orders={len(source['orders']):,}, items={len(source['order_items']):,}, "
          f"customers={len(source['customers']):,}, payments={len(early):,}")
    print(f"Batch 2: delayed_payments={len(delayed):,}, replayed_payments={len(replay):,}, "
          f"orphan_payments={len(orphans):,}, invalid_payment_rows={len(invalid_payments):,}")
    print(f"Additional invalid rows: orders={len(invalid_orders)}, items={len(invalid_items)}, "
          f"payments={len(invalid_payments)} (target approximately 2% of source rows)")

if __name__ == "__main__":
    main()
