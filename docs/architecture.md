# ChronosLedger Architecture

## Current local execution

```mermaid
flowchart TD
    A[Olist CSV files] --> B[Batch splitter]
    B --> C[Batch 1]
    B --> D[Batch 2]
    C --> E[Python validation and deduplication]
    D --> E
    E --> F[Silver Parquet]
    E --> G[Quarantine with error_reason]
    F --> H[Order/payment reconciliation]
    H --> I[Delivery SLA calculation]
    I --> J[Gold fact and monthly KPI Parquet]
    J --> K[Verification scripts and tests]
```

## Proposed AWS deployment (not yet deployed)

```mermaid
flowchart TD
    A[Batch uploader] --> B[S3 bronze]
    B --> C[S3 ObjectCreated notification]
    C --> D[SQS ingestion queue]
    D --> E[Lambda event registrar]
    E --> F[(DynamoDB batch registry)]
    F --> G{All expected files complete?}
    G -->|No| F
    G -->|Yes| H[Reconciliation / ETL compute]
    H --> I[S3 silver]
    H --> J[S3 quarantine]
    H --> K[S3 gold]
    K --> L[Glue Data Catalog]
    L --> M[Athena]
    D -->|Repeated failures| N[SQS DLQ]
```

The batch registry is important: S3 events are per object, while reconciliation requires a complete and consistent batch. The production design must also tolerate duplicate notifications and retries. This diagram is a design proposal and must not be presented as evidence of a live AWS deployment.
