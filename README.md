# ChronosLedger — Event-Driven Order Reconciliation & SLA Lakehouse

[![Tests](https://github.com/aswinb230214ee/chronosledger-cloud-data-engineering/actions/workflows/tests.yml/badge.svg)](https://github.com/aswinb230214ee/chronosledger-cloud-data-engineering/actions/workflows/tests.yml)

A cloud-data-engineering project based on the NIT Calicut ChronosLedger use case and the Olist Brazilian E-Commerce public dataset. The local implementation simulates incremental order and payment ingestion, validates records, quarantines invalid rows, deduplicates by natural keys, reconciles financial totals, calculates delivery SLAs, and produces Parquet analytical outputs.

> **Project status:** The Python pipeline and local automated tests run locally. The AWS architecture in this repository is a design target, not a deployed environment. Do not interpret the architecture diagram or SQL templates as proof of live AWS resources.

## Problem being addressed

E-commerce order, item, customer, and payment records may arrive in separate batches. Payment confirmations can be delayed, retries can replay duplicate records, malformed rows can arrive, and some payments may refer to orders that do not exist. ChronosLedger simulates these conditions and produces traceable reconciliation and SLA outputs.

## Implemented capabilities

- Deterministic Batch 1 / Batch 2 generation from the four required Olist CSV files.
- Delayed payment simulation, replayed payment rows, synthetic orphan payments, and injected invalid rows.
- Row-level validation with an `error_reason` quarantine column.
- Natural-key deduplication for orders, items, payments, and customers.
- Separate pre-aggregation of items and payments before joining, avoiding many-to-many total inflation.
- Order reconciliation statuses: `MATCHED`, `UNPAID_PENDING`, `AMOUNT_MISMATCH`, and `ORPHAN_PAYMENT`.
- Delivery lateness and delay-day calculations, with null SLA values when delivery date is missing.
- Parquet silver and gold outputs, monthly/state KPIs, and payment-method breakdown.
- Automated unit and end-to-end tests.

## Architecture

### Local implementation (currently runnable)

```mermaid
flowchart TD
    A[Olist CSV dataset] --> B[Deterministic batch splitter]
    B --> C[Batch 1]
    B --> D[Batch 2: delayed, replayed, orphan and invalid rows]
    C --> E[Python validation and deduplication]
    D --> E
    E --> F[Silver Parquet tables]
    E --> G[Quarantine Parquet records with error_reason]
    F --> H[Reconciliation and SLA calculations]
    H --> I[Gold fact and KPI Parquet tables]
    I --> J[Local verification and SQL-ready analytical data]
```

### Intended AWS architecture (design only; not deployed)

```mermaid
flowchart TD
    A[Batch uploader] --> B[S3 bronze prefix]
    B -->|ObjectCreated notification| C[SQS ingestion queue]
    C --> D[Lambda event registrar]
    D --> E[(DynamoDB batch/file registry)]
    E --> F{All required batch files complete?}
    F -->|No| E
    F -->|Yes| G[Managed reconciliation / ETL job]
    G --> H[S3 silver prefix]
    G --> I[S3 quarantine prefix]
    G --> J[S3 gold prefix]
    J --> K[Glue Data Catalog]
    K --> L[Amazon Athena]
    C -->|Repeated failures| M[SQS dead-letter queue]
```

The AWS flow is a proposed design. It has not been provisioned or demonstrated in AWS. Batch-completion coordination is required so that reconciliation does not run against a partially uploaded batch.

## Technology stack

| Area | Technology | Current status |
|---|---|---|
| Data preparation | Python, Pandas | Implemented locally |
| Columnar storage | PyArrow / Parquet | Implemented locally |
| Testing | Pytest | Implemented locally |
| Cloud object storage | Amazon S3 | Planned |
| Event queue and failure handling | Amazon SQS + DLQ | Planned |
| Event processing | AWS Lambda | Planned |
| Batch state tracking | Amazon DynamoDB | Planned |
| Catalog and SQL | AWS Glue Data Catalog + Athena | SQL templates prepared; cloud tables not deployed |
| Infrastructure as Code | Terraform | Design/planning stage |
| CI | GitHub Actions | Workflow included in this repository |

## Dataset

Download the [Olist Brazilian E-Commerce dataset from Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). Place these four files directly inside `data/raw/`:

- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_customers_dataset.csv`

The CSV data is not committed to this repository. Follow Kaggle's dataset terms when downloading and using it.

## Run locally on Windows PowerShell

The commands below use the virtual-environment Python executable directly. This avoids depending on global Python PATH configuration or PowerShell script activation.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Put the four CSV files in `data/raw/`, then generate the batches:

```powershell
.\.venv\Scripts\python.exe scripts/prepare_batches.py --input-dir data/raw --output-dir data/batches
```

Process Batch 1 and Batch 2 in order:

```powershell
.\.venv\Scripts\python.exe scripts/run_pipeline.py --batch-dir data/batches/batch_1 --output-dir output
.\.venv\Scripts\python.exe scripts/run_pipeline.py --batch-dir data/batches/batch_2 --output-dir output
```

Replay Batch 2 to exercise the idempotency path:

```powershell
.\.venv\Scripts\python.exe scripts/run_pipeline.py --batch-dir data/batches/batch_2 --output-dir output
```

Run automated tests:

```powershell
.\.venv\Scripts\python.exe -m pytest -v
```

Build the order-level transition report and verify the Parquet outputs:

```powershell
.\.venv\Scripts\python.exe scripts/build_transition_audit.py
.\.venv\Scripts\python.exe scripts/verify_outputs.py
```

## Output layout

```text
output/
├── silver/
│   ├── orders/
│   ├── order_items/
│   ├── payments/
│   └── customers/
├── quarantine/
│   └── <table>/                 # Parquet records with error_reason
├── gold/
│   ├── fact_order_reconciliation/
│   ├── agg_state_monthly_kpis/
│   └── payment_method_breakdown/
└── reports/
    ├── batch_1_metrics.json
    ├── batch_2_metrics.json
    ├── transition_summary.json
    └── order_status_transitions.csv
```

## Data quality and reconciliation rules

| Table | Natural key |
|---|---|
| Orders | `order_id` |
| Order items | (`order_id`, `order_item_id`) |
| Payments | (`order_id`, `payment_sequential`) |
| Customers | `customer_id` |

Expected order value is calculated as `SUM(price + freight_value)` after item aggregation. Paid value is calculated as `SUM(payment_value)` after payment aggregation. The two aggregates are joined to orders only after aggregation.

- `MATCHED`: order exists and the absolute expected/paid difference is at most 0.01.
- `UNPAID_PENDING`: order exists and paid total is zero.
- `AMOUNT_MISMATCH`: order exists, a payment exists, and the difference exceeds 0.01.
- `ORPHAN_PAYMENT`: a valid payment exists without a matching order.

The local output includes orphan-only rows in the reconciliation fact output so that those payments are visible. The monthly order KPI calculation excludes orphan-only rows because they are not actual orders.

## Idempotency and production limitations

The local starter uses natural-key deduplication and deterministic table rewrites. This makes repeated local batch processing reproducible, but it is not a concurrent, transactional multi-writer storage design. A production cloud implementation needs transaction-safe upserts/merges or a carefully coordinated partition-replacement strategy, durable batch/file state, retry handling, and concurrency controls.

## SQL templates

The `sql/` directory contains Athena DDL and analytical query templates. They require the gold Parquet folders to be uploaded to S3 and registered in the Glue Data Catalog before they can run. Replace the example S3 bucket path in the DDL with the real bucket URI. No Athena tables are currently deployed by this repository.

## Demo checklist

See [`demo/demo_script.md`](demo/demo_script.md) for the local demo flow and the evidence to capture. Only describe AWS components as deployed after they have actually been provisioned and tested.

## Repository safety

Do not commit raw Olist CSV files, generated `output/` data, `.venv/`, AWS credentials, Kaggle credentials, `.env` files, or Terraform state. The repository's `.gitignore` is intended to exclude these items; always inspect `git status` before pushing.

## Reference

NIT Calicut Hackathon — Cloud & Data Engineering Track, ChronosLedger problem statement. Dataset: Olist Brazilian E-Commerce Public Dataset.
