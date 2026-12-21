# ChronosLedger final hackathon demo runbook

Target duration: 7–9 minutes. Use only results actually produced during the demo. The AWS section is conditional until deployment is completed.

## Demo order

1. **Problem (45 sec):** orders, items, customers and payments arrive independently; delayed callbacks, retries, bad rows and late deliveries complicate reconciliation.
2. **Architecture (60 sec):** show S3 bronze, SQS buffer/DLQ, Lambda registrar, DynamoDB batch tracker, Glue/Iceberg silver and gold, and Athena.
3. **Batch 1 (60 sec):** upload the four Batch 1 CSVs and completion manifest. Show the batch state and Glue run. Query `UNPAID_PENDING` count.
4. **Batch 2 (90 sec):** upload delayed payments, replayed duplicates, orphan payments and injected invalid rows. Show prior pending orders changing to MATCHED/AMOUNT_MISMATCH; show quarantine and orphan rows.
5. **Idempotency (45 sec):** replay Batch 2. Show silver payment natural-key count and gold totals remain unchanged.
6. **DLQ (45 sec):** send a deliberately malformed test SQS message in a controlled environment; show it is retried and redriven to the DLQ. Do not poison the main demo batch.
7. **SQL/cost (60 sec):** run monthly KPIs and payment-method view. Compare full-table and single-month query `Data scanned` in Athena.
8. **IaC/security (45 sec):** show Terraform resources, S3 public-access block/encryption/lifecycle, IAM policies, no credentials in repo, and GitHub CI tests.

## Local fallback (works without AWS)

```powershell
.\.venv\Scripts\python.exe -m pytest -v
.\.venv\Scripts\python.exe scripts/prepare_batches.py
.\.venv\Scripts\python.exe scripts/run_pipeline.py --batch-dir data/batches/batch_1 --output-dir output
.\.venv\Scripts\python.exe scripts/run_pipeline.py --batch-dir data/batches/batch_2 --output-dir output
.\.venv\Scripts\python.exe scripts/build_transition_audit.py
.\.venv\Scripts\python.exe scripts/verify_outputs.py
```

## Evidence to capture

- S3 bronze objects for batch_1 and batch_2.
- SQS ingestion queue metrics and an intentionally failed message in DLQ.
- DynamoDB control row showing `SUCCEEDED` and metrics JSON.
- Glue job run succeeded for each batch.
- S3 quarantine Parquet files and `error_reason` field.
- Glue Catalog Iceberg table names.
- Athena query results and bytes scanned for both partition-pruning queries.
- Terraform source and plan summary (hide account-specific identifiers).
- GitHub Actions green test run.

## Honest status language

Until the cloud path has actually run end-to-end, say: “The local pipeline is tested. The AWS architecture and deployment code are prepared; AWS integration is in validation.” Do not claim a live DLQ, live Athena scan comparison or live Glue result before capturing that evidence.
