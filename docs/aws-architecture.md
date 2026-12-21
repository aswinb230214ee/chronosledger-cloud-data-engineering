# ChronosLedger AWS architecture

## End-to-end flow

```mermaid
flowchart TD
  U[Batch uploader] -->|CSV objects then completion manifest| S3[(S3 bronze/)]
  S3 -->|ObjectCreated events| Q[SQS ingestion queue]
  Q --> L[Lambda event registrar]
  L --> D[(DynamoDB batch registry)]
  L -->|manifest + expected files present| G[AWS Glue 5.1 Spark ETL]
  Q --> DLQ[SQS DLQ]
  G --> V[S3 quarantine/ Parquet]
  G --> SI[(Iceberg silver tables)]
  SI --> GO[(Iceberg gold fact + KPI)]
  GO --> A[Amazon Athena]
  L --> CW[CloudWatch]
  G --> CW
```

## Batch completion protocol

1. The uploader sends each CSV to `bronze/<batch_id>/<filename>`.
2. It sends `_BATCH_COMPLETE.json` last. The manifest includes the batch ID, expected filenames and a mapping of files to logical tables.
3. S3 notifications are asynchronous and can be duplicated or arrive out of order. The Lambda registrar writes file receipts and the manifest into DynamoDB.
4. The Lambda queries the batch partition with a strongly consistent read. It starts Glue only after every manifest-declared file has a receipt.
5. A conditional update on the control item prevents concurrent event handlers from starting multiple Glue runs in normal operation. Iceberg MERGE makes retries data-idempotent. The handler uses partial SQS batch failure reporting.

## Data layout

- `bronze/<batch_id>/`: original CSVs and completion manifest.
- `quarantine/<table>/<batch_id>/`: invalid rows with `error_reason`, in Parquet.
- Glue Catalog database `chronosledger`: Iceberg silver and gold tables in `warehouse/`.
- `athena-results/`: query result output.
- `artifacts/glue/`: Glue ETL source.

## Reliability notes

- S3 event notifications and Lambda/SQS delivery are at-least-once; duplicate events are expected and must be harmless.
- SQS visibility timeout is set to six times the event registrar Lambda timeout.
- Source queue redrive policy sends repeatedly failing messages to the DLQ.
- The ETL job is serialized by Glue `max_concurrent_runs = 1` and uses Iceberg MERGE on natural keys.
- A process failure after Glue starts but before the Lambda stores its run ID can cause a retry to start a second run after the lease expires. The ETL is designed to be data-idempotent; inspect DynamoDB/Glue run history if this rare recovery path occurs.

## Important implementation interpretation

The local implementation and AWS ETL preserve orphan payments in `fact_order_reconciliation` as rows with a payment order ID but no matching order record. This makes `ORPHAN_PAYMENT` observable even though the nominal fact grain is one row per existing order.
