import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lambda_src"))

from handler import extract_s3_notifications, parse_bronze_key, validate_manifest


def test_parse_s3_event_decodes_url_encoded_key():
    body = json.dumps({"Records": [{
        "eventSource": "aws:s3",
        "s3": {"bucket": {"name": "test-bucket"}, "object": {"key": "bronze%2Fbatch_1%2Forder+items.csv"}}
    }]})
    assert extract_s3_notifications(body) == [{
        "bucket": "test-bucket", "key": "bronze/batch_1/order items.csv"
    }]


def test_parse_bronze_key_and_ignore_other_prefix():
    assert parse_bronze_key("bronze/batch_2/payments.csv") == ("batch_2", "payments.csv")
    assert parse_bronze_key("silver/orders/file.parquet") is None


def test_manifest_validation_rejects_paths_and_duplicate_files():
    valid = {"batch_id": "batch_1", "expected_files": ["orders.csv", "payments.csv"]}
    assert validate_manifest(valid, "batch_1") == ["orders.csv", "payments.csv"]
    try:
        validate_manifest({"batch_id": "batch_1", "expected_files": ["../secrets.csv"]}, "batch_1")
    except ValueError:
        pass
    else:
        raise AssertionError("Manifest path traversal should be rejected")
    try:
        validate_manifest({"batch_id": "batch_1", "expected_files": ["orders.csv", "orders.csv"]}, "batch_1")
    except ValueError:
        pass
    else:
        raise AssertionError("Duplicate manifest files should be rejected")
