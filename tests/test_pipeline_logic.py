import pandas as pd
from src.pipeline import _validate, _merge_silver, KEYS

def test_invalid_payment_rows_are_quarantined():
    df = pd.DataFrame([
        {"order_id": "ok", "payment_sequential": 1, "payment_value": 10, "payment_type": "card"},
        {"order_id": None, "payment_sequential": 1, "payment_value": 10, "payment_type": "card"},
        {"order_id": "bad", "payment_sequential": 1, "payment_value": -1, "payment_type": "card"},
    ])
    clean, quarantine = _validate(df, "payments")
    assert len(clean) == 1
    assert len(quarantine) == 2
    assert quarantine["error_reason"].str.len().gt(0).all()

def test_natural_key_deduplication_is_idempotent():
    first = pd.DataFrame([
        {"order_id": "o1", "payment_sequential": 1, "payment_value": 20},
    ])
    replay = pd.DataFrame([
        {"order_id": "o1", "payment_sequential": 1, "payment_value": 20},
    ])
    combined = pd.concat([first, replay], ignore_index=True)
    result = _merge_silver(pd.DataFrame(), combined, "payments")
    assert len(result) == 1
    assert result["payment_value"].sum() == 20

def test_orders_use_order_id_natural_key():
    assert KEYS["orders"] == ["order_id"]
