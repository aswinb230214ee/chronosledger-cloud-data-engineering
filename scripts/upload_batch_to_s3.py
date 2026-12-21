"""Upload one generated batch to S3; dry-run is the default.

The completion manifest is uploaded last. This is the batch-completion signal
used by the S3/SQS/Lambda registrar.
"""
import argparse
import json
from pathlib import Path

import boto3

TABLE_PREFIXES = {
    "orders": "orders",
    "order_items": "order_items",
    "payments": "payments",
    "customers": "customers",
}


def table_for_filename(name: str) -> str:
    for table_name, prefix in TABLE_PREFIXES.items():
        if name == f"{prefix}.csv" or name.startswith(f"{prefix}_"):
            return table_name
    raise ValueError(f"Unexpected CSV filename in batch: {name}")


def main():
    parser = argparse.ArgumentParser(description="Upload a ChronosLedger batch to S3 (dry-run by default).")
    parser.add_argument("--batch-dir", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--profile", default="chronosledger-deploy")
    parser.add_argument("--region", default="ap-south-1")
    parser.add_argument("--upload", action="store_true", help="Actually upload files; without this flag only show the plan")
    args = parser.parse_args()

    folder = Path(args.batch_dir)
    if not folder.is_dir():
        raise NotADirectoryError(folder)
    csv_files = sorted(folder.glob("*.csv"))
    if not csv_files:
        raise ValueError(f"No CSV files found in {folder}")

    files_by_table = {name: [] for name in TABLE_PREFIXES}
    for path in csv_files:
        files_by_table[table_for_filename(path.name)].append(path.name)

    manifest = {
        "schema_version": 1,
        "batch_id": args.batch_id,
        "expected_files": [path.name for path in csv_files],
        "files": files_by_table,
    }
    manifest_key = f"bronze/{args.batch_id}/_BATCH_COMPLETE.json"
    print(f"Bucket: {args.bucket}")
    print(f"Batch: {args.batch_id}")
    print("Files (manifest will be sent last):")
    for path in csv_files:
        print(f"  bronze/{args.batch_id}/{path.name}  ({path.stat().st_size:,} bytes)")
    print(f"  {manifest_key}")

    if not args.upload:
        print("DRY RUN ONLY. Add --upload after deployment/billing approval to send objects to AWS.")
        return

    session = boto3.Session(profile_name=args.profile, region_name=args.region)
    client = session.client("s3")
    for path in csv_files:
        key = f"bronze/{args.batch_id}/{path.name}"
        client.upload_file(str(path), args.bucket, key, ExtraArgs={"ContentType": "text/csv"})
        print(f"Uploaded: s3://{args.bucket}/{key}")

    client.put_object(
        Bucket=args.bucket,
        Key=manifest_key,
        Body=json.dumps(manifest, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"Uploaded completion manifest: s3://{args.bucket}/{manifest_key}")


if __name__ == "__main__":
    main()
