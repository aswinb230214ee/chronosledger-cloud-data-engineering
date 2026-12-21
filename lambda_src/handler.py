"""S3->SQS batch registrar. The Glue job is started only after the manifest
and all files declared by that manifest have been observed in DynamoDB.

This Lambda deliberately does not parse the CSVs; Glue owns the ETL workload.
"""
from __future__ import annotations

import json
import logging
import os
import time
from urllib.parse import unquote_plus

logger = logging.getLogger()
logger.setLevel(logging.INFO)

CONTROL_KEY = "__CONTROL__"
MANIFEST_NAME = "_BATCH_COMPLETE.json"


def extract_s3_notifications(body: str) -> list[dict]:
    """Parse an SQS message body containing an S3 event notification."""
    payload = json.loads(body)
    if payload.get("Event") == "s3:TestEvent":
        return []
    records = payload.get("Records")
    if not isinstance(records, list):
        raise ValueError("SQS body is not a supported S3 event notification")
    results = []
    for record in records:
        if record.get("eventSource") != "aws:s3":
            continue
        s3_record = record.get("s3", {})
        bucket = s3_record.get("bucket", {}).get("name")
        key = s3_record.get("object", {}).get("key")
        if not bucket or not key:
            raise ValueError("S3 event is missing bucket or object key")
        results.append({"bucket": bucket, "key": unquote_plus(key)})
    return results


def parse_bronze_key(key: str) -> tuple[str, str] | None:
    """Return (batch_id, basename) for keys shaped bronze/<batch>/<file>."""
    if not key.startswith("bronze/"):
        return None
    remainder = key[len("bronze/"):]
    parts = remainder.split("/")
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError(f"Unexpected bronze key shape: {key}")
    batch_id, filename = parts
    if batch_id in {".", ".."} or ".." in batch_id:
        raise ValueError("Invalid batch ID")
    return batch_id, filename


def validate_manifest(document: dict, batch_id: str) -> list[str]:
    """Validate a batch manifest and return its expected CSV basenames."""
    if document.get("batch_id") != batch_id:
        raise ValueError("Manifest batch_id does not match its S3 key")
    expected = document.get("expected_files")
    if not isinstance(expected, list) or not expected:
        raise ValueError("Manifest expected_files must be a non-empty list")
    cleaned = []
    for filename in expected:
        if (
            not isinstance(filename, str)
            or not filename.endswith(".csv")
            or "/" in filename
            or "\\" in filename
            or filename in {".", ".."}
        ):
            raise ValueError(f"Invalid expected CSV filename: {filename!r}")
        cleaned.append(filename)
    if len(set(cleaned)) != len(cleaned):
        raise ValueError("Manifest expected_files contains duplicates")
    return cleaned


def _mark_job_failed(table, batch_id: str, message: str) -> None:
    table.update_item(
        Key={"batch_id": batch_id, "file_key": CONTROL_KEY},
        UpdateExpression="SET job_status = :failed, last_error = :error, updated_at = :now",
        ExpressionAttributeValues={
            ":failed": "FAILED",
            ":error": message[:1000],
            ":now": int(time.time()),
        },
    )


def _maybe_start_glue(batch_id: str, bucket: str, table, glue_client, job_name: str, database: str) -> None:
    from boto3.dynamodb.conditions import Key
    from botocore.exceptions import ClientError

    control_response = table.get_item(
        Key={"batch_id": batch_id, "file_key": CONTROL_KEY},
        ConsistentRead=True,
    )
    control = control_response.get("Item")
    if not control or not control.get("expected_files"):
        return

    query = table.query(
        KeyConditionExpression=Key("batch_id").eq(batch_id),
        ConsistentRead=True,
    )
    received = {
        item["file_key"] for item in query.get("Items", [])
        if item.get("file_key") != CONTROL_KEY
    }
    required = {f"bronze/{batch_id}/{name}" for name in control["expected_files"]}
    if not required.issubset(received):
        table.update_item(
            Key={"batch_id": batch_id, "file_key": CONTROL_KEY},
            UpdateExpression="SET job_status = :waiting, updated_at = :now",
            ConditionExpression="attribute_not_exists(job_status) OR job_status = :waiting",
            ExpressionAttributeValues={":waiting": "WAITING_FOR_FILES", ":now": int(time.time())},
        )
        return

    now = int(time.time())
    # A short lease prevents parallel S3 events from launching duplicate Glue runs.
    # Iceberg MERGE makes a retried ETL run data-idempotent if a process crashes
    # between StartJobRun and the DynamoDB status update.
    try:
        table.update_item(
            Key={"batch_id": batch_id, "file_key": CONTROL_KEY},
            UpdateExpression="SET job_status = :starting, lease_expires_at = :lease, updated_at = :now",
            ConditionExpression=(
                "attribute_not_exists(job_status) OR job_status = :waiting OR job_status = :failed "
                "OR (job_status = :starting AND lease_expires_at < :now)"
            ),
            ExpressionAttributeValues={
                ":starting": "STARTING",
                ":waiting": "WAITING_FOR_FILES",
                ":failed": "FAILED",
                ":lease": now + 300,
                ":now": now,
            },
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            logger.info("Batch %s is already starting/running/complete", batch_id)
            return
        raise

    try:
        response = glue_client.start_job_run(
            JobName=job_name,
            Arguments={
                "--S3_BUCKET": bucket,
                "--BATCH_ID": batch_id,
                "--MANIFEST_KEY": f"bronze/{batch_id}/{MANIFEST_NAME}",
                "--DATABASE": database,
                "--BATCH_TABLE": table.name,
            },
        )
        table.update_item(
            Key={"batch_id": batch_id, "file_key": CONTROL_KEY},
            UpdateExpression="SET job_status = :running, glue_job_run_id = :run_id, updated_at = :now",
            ExpressionAttributeValues={
                ":running": "RUNNING",
                ":run_id": response["JobRunId"],
                ":now": int(time.time()),
            },
        )
        logger.info(json.dumps({"event": "glue_job_started", "batch_id": batch_id, "job_run_id": response["JobRunId"]}))
    except Exception as exc:
        _mark_job_failed(table, batch_id, str(exc))
        raise


def process_s3_object(bucket: str, key: str, s3_client, table, glue_client,
                      job_name: str, database: str) -> None:
    parsed = parse_bronze_key(key)
    if parsed is None:
        logger.info("Ignoring object outside bronze/: %s", key)
        return
    batch_id, filename = parsed
    now = int(time.time())

    if filename == MANIFEST_NAME:
        response = s3_client.get_object(Bucket=bucket, Key=key)
        manifest = json.loads(response["Body"].read().decode("utf-8"))
        expected_files = validate_manifest(manifest, batch_id)
        table.update_item(
            Key={"batch_id": batch_id, "file_key": CONTROL_KEY},
            UpdateExpression=(
                "SET expected_files = :files, manifest_seen = :yes, updated_at = :now, "
                "job_status = if_not_exists(job_status, :waiting)"
            ),
            ExpressionAttributeValues={
                ":files": expected_files,
                ":yes": True,
                ":now": now,
                ":waiting": "WAITING_FOR_FILES",
            },
        )
    elif filename.endswith(".csv"):
        table.put_item(Item={
            "batch_id": batch_id,
            "file_key": key,
            "status": "RECEIVED",
            "filename": filename,
            "bucket": bucket,
            "received_at": now,
        })
    else:
        logger.info("Ignoring unsupported bronze object: %s", key)
        return

    _maybe_start_glue(batch_id, bucket, table, glue_client, job_name, database)


def lambda_handler(event, context):
    import boto3

    table_name = os.environ["BATCH_TABLE"]
    job_name = os.environ["GLUE_JOB_NAME"]
    database = os.environ["GLUE_DATABASE"]
    dynamodb_table = boto3.resource("dynamodb").Table(table_name)
    s3_client = boto3.client("s3")
    glue_client = boto3.client("glue")

    failures = []
    for message in event.get("Records", []):
        try:
            for notification in extract_s3_notifications(message["body"]):
                process_s3_object(
                    notification["bucket"], notification["key"],
                    s3_client, dynamodb_table, glue_client, job_name, database,
                )
        except Exception:
            logger.exception("Failed SQS message %s", message.get("messageId", "unknown"))
            failures.append({"itemIdentifier": message["messageId"]})

    return {"batchItemFailures": failures}
