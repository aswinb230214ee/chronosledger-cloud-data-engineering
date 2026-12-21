# ChronosLedger — Event-Driven Order Reconciliation & SLA Lakehouse

[![Python tests](https://github.com/aswinb230214ee/chronosledger-cloud-data-engineering/actions/workflows/tests.yml/badge.svg)](https://github.com/aswinb230214ee/chronosledger-cloud-data-engineering/actions/workflows/tests.yml)

A cloud-data-engineering implementation of the NIT Calicut ChronosLedger use case using the Olist Brazilian E-Commerce public dataset.

The local Python implementation simulates incremental order and payment ingestion, validates records, quarantines invalid rows, deduplicates natural keys, reconciles financial totals, calculates delivery SLAs and produces Parquet analytical outputs.

> **Implementation status:** The local pipeline has been run against Olist. Nine automated tests passed in the latest local verification, and the AWS Python files passed compilation checks. The AWS infrastructure is a deployment candidate, not a deployed environment. Do not describe AWS resources as live until deployment and end-to-end cloud testing have actually been completed.

## 1. Business problem

E-commerce order, item, customer and payment records may arrive in separate batches. Payment confirmations can be delayed, retries can replay duplicate records, malformed rows can arrive, and some payments may refer to orders that do not exist.

ChronosLedger simulates these conditions and produces traceable financial reconciliation and delivery SLA outputs.

## 2. Implemented capabilities

- Deterministic Batch 1 and Batch 2 generation from the four Olist CSV files.
- Delayed payment simulation, replayed payment rows, synthetic orphan payments and injected invalid rows.
- Row-level validation with an `error_reason` quarantine column.
- Natural-key deduplication for orders, items, payments and customers.
- Separate pre-aggregation of items and payments before joining, avoiding many-to-many total inflation.
- Order reconciliation statuses: `MATCHED`, `UNPAID_PENDING`, `AMOUNT_MISMATCH` and `ORPHAN_PAYMENT`.
- Delivery lateness and delay-day calculations, with null SLA values when delivery dates are missing.
- Local Parquet silver and gold outputs, monthly/state KPIs and payment-method breakdown.
- Automated unit, end-to-end and AWS event-handler tests.

## 3. Architecture

### Local implementation — runnable pipeline

```mermaid
flowchart TD
    A[Olist CSV dataset] --> B[Deterministic batch splitter]
    B --> C[Batch 1]
    B --> D[Batch 2: delayed, replayed, orphan and invalid rows]
    C --> E[Python validation and deduplication]
    D --> E
    E --> F[Silver Parquet tables]
    E --> G[Quarantine Parquet records]
    F --> H[Reconciliation and SLA calculations]
    H --> I[Gold fact and KPI Parquet tables]
    I --> J[Local verification and SQL-ready analytical data]
```

### Intended AWS architecture — design only, not deployed

```mermaid
flowchart TD
    A[Batch uploader] --> B[S3 bronze prefix]
    B -->|ObjectCreated notification| C[SQS ingestion queue]
    C --> D[Lambda event registrar]
    D --> E[(DynamoDB batch/file registry)]
    E --> F{All expected files registered?}
    F -->|No| E
    F -->|Yes| G[AWS Glue ETL job]
    G --> H[Iceberg silver tables]
    G --> I[S3 quarantine prefix]
    H --> J[Iceberg gold fact and KPI tables]
    J --> K[Glue Data Catalog]
    K --> L[Amazon Athena]
    C -->|Repeated failures| M[SQS dead-letter queue]
    D --> N[CloudWatch Logs]
    G --> N
```

The AWS event handler registers uploaded objects and uses a completion manifest to determine whether all expected CSV files have arrived. Glue processing starts only after batch completion has been established.

The Glue job performs validation, natural-key deduplication, Iceberg `MERGE` operations, reconciliation and KPI generation.

The AWS Iceberg tables use the S3 `warehouse/` location and Glue Data Catalog metadata. Quarantine records are written separately.

S3 notifications and SQS messages can be duplicated or arrive out of order. The batch registry and job-start coordination must therefore handle retries and repeated events safely.

## 4. Technology stack

| Area | Technology | Implementation status |
|---|---|---|
| Data preparation | Python, Pandas | Implemented locally |
| Columnar storage | PyArrow / Parquet | Implemented locally |
| Testing | Pytest | Nine tests passed locally |
| Cloud object storage | Amazon S3 | Terraform deployment candidate |
| Event queue and failure handling | Amazon SQS + DLQ | Terraform deployment candidate |
| Event processing | AWS Lambda | Handler implemented |
| Batch state tracking | Amazon DynamoDB | Terraform deployment candidate |
| Managed ETL | AWS Glue 5.1 / Spark | ETL job implemented |
| Table format | Apache Iceberg | Configured in AWS ETL design |
| Catalog and SQL | Glue Data Catalog + Athena | SQL templates prepared |
| Infrastructure as Code | Terraform | Configuration and planning completed locally |
| CI | GitHub Actions | Test and Python compilation workflow included |

## 5. Dataset

Download the [Olist Brazilian E-Commerce dataset from Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

Place these four files directly inside `data/raw/`:

- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_customers_dataset.csv`

The CSV data is not committed to this repository. Follow Kaggle's dataset terms when downloading and using it.

## 6. Run locally on Windows PowerShell

Requirements: Python 3.12+, Git and the four Olist CSV files in `data/raw/`.

Create the virtual environment and install dependencies:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Generate the batches:

```powershell
.\.venv\Scripts\python.exe scripts/prepare_batches.py --input-dir data/raw --output-dir data/batches
```

Process Batch 1 and Batch 2 in order:

```powershell
.\.venv\Scripts\python.exe scripts/run_pipeline.py --batch-dir data/batches/batch_1 --output-dir output

.\.venv\Scripts\python.exe scripts/run_pipeline.py --batch-dir data/batches/batch_2 --output-dir output
```

Replay Batch 2 to exercise the local idempotency path:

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

### Historical local-run results

The locally observed full-dataset results included:

| Metric | Result |
|---|---:|
| Orders | 99,441 |
| Previously pending orders resolved after Batch 2 | 9,635 |
| Synthetic orphan payments | 1,039 |
| Quarantined Batch 2 rows | 8,308 |

These are historical local-run results, not AWS results.

## 7. Local output layout

```text
output/
├── silver/
│   ├── orders/
│   ├── order_items/
│   ├── payments/
│   └── customers/
├── quarantine/
│   └── <table>/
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

The local output layout is separate from the AWS Iceberg warehouse layout.

## 8. Data quality and reconciliation rules

### Natural keys

| Table | Natural key |
|---|---|
| Orders | `order_id` |
| Order items | (`order_id`, `order_item_id`) |
| Payments | (`order_id`, `payment_sequential`) |
| Customers | `customer_id` |

Expected order value is calculated as `SUM(price + freight_value)` after item aggregation. Paid value is calculated as `SUM(payment_value)` after payment aggregation.

The two aggregates are joined to orders only after aggregation, avoiding many-to-many total inflation.

### Reconciliation statuses

- `MATCHED`: The order exists and the absolute expected/paid difference is at most 0.01.
- `UNPAID_PENDING`: The order exists and its paid total is zero.
- `AMOUNT_MISMATCH`: The order exists, a payment exists, and the difference exceeds 0.01.
- `ORPHAN_PAYMENT`: A valid payment exists without a matching order.

The local output includes orphan-only rows in the reconciliation fact output so that those payments remain visible. Monthly order KPI calculations exclude orphan-only rows because they are not actual orders.

## 9. Idempotency and production limitations

The local pipeline uses natural-key deduplication and deterministic table rewrites. This makes repeated local batch processing reproducible, but it is not a concurrent, transactional multi-writer storage design.

The AWS implementation uses Iceberg `MERGE` operations for natural-key upserts and incremental reconciliation updates. Runtime testing is still required for repeated notifications, empty CSV inputs, concurrent or repeated job starts, delayed payment updates and retry handling.

Local test success does not establish successful cloud deployment.

## 10. SQL templates and analytics

The `sql/` directory contains Athena DDL and analytical query templates for:

- Reconciliation status summaries.
- Monthly state-level KPIs.
- Payment-method breakdown.
- Unpaid and mismatched orders.
- Late-delivery analysis.
- Partition-pruning comparisons.

For the AWS Iceberg design, the Glue ETL job must first create and populate the catalogued silver and gold tables.

The `03_payment_method_breakdown.sql` script creates an Athena view over `silver_payments`. Run it after that table exists.

**Important:** `01_create_gold_tables.sql` contains legacy external-Parquet DDL with placeholder S3 paths. It is not the authoritative table-creation mechanism for the current AWS Iceberg design. Review and adapt it before use. Do not run it unchanged alongside the Iceberg table definitions.

The monthly KPI display query uses the already aggregated KPI table directly; avoid aggregating those KPI percentages and customer counts a second time without a defined aggregation requirement.

## 11. AWS deployment candidate

See [docs/aws-deployment.md](docs/aws-deployment.md) for deployment preparation.

The Terraform configuration describes:

- A private encrypted S3 bucket with a bronze lifecycle expiration policy.
- S3 ObjectCreated notifications routed through an SQS standard queue.
- An SQS dead-letter queue with a redrive policy.
- A Lambda event registrar.
- A DynamoDB batch/file registry with on-demand billing.
- An AWS Glue 5.1 Spark job using Apache Iceberg format v2.
- A Glue Data Catalog database.
- An Athena workgroup with a per-query scanned-bytes cutoff.
- IAM execution roles and policies.
- CloudWatch log groups and a DLQ alarm.

These are intended resources, not proof of a live AWS environment. Terraform validation and planning do not create resources or demonstrate successful runtime behavior.

### AWS cost and deployment safety

AWS resources can incur charges. Credits may be limited, may expire, or may not cover every service. Glue and Athena usage can incur charges. Budget alerts are not hard spending caps.

The adult billing owner must review pricing, credit eligibility and possible charges and explicitly approve deployment before `terraform apply` or uploading data to AWS.

## 12. Demo checklist

For the local demo, see [demo/demo_script.md](demo/demo_script.md).

For the AWS release and hackathon presentation, see:

- [Final demo runbook](docs/final-demo-runbook.md)
- [Judge questions and answers](docs/judge-qa.md)
- [Presentation speaker notes](docs/presentation-speaker-notes.md)
- [AWS architecture](docs/aws-architecture.md)
- [AWS deployment guide](docs/aws-deployment.md)

Only describe AWS components as deployed after verifying the actual AWS console, CLI, Glue job, Athena query and SQS dead-letter queue evidence.

## 13. Repository layout

```text
src/                  Local Pandas implementation
scripts/              Batch generation, local execution and AWS uploader
lambda_src/           S3/SQS manifest registrar
glue_jobs/            AWS Glue Spark/Iceberg ETL job
terraform/            Infrastructure as Code
sql/                  Athena serving and partition-pruning queries
demo/                 Local demonstration script
docs/                 Architecture, decisions, deployment and demo runbooks
tests/                Local and Lambda-handler tests
```

## 14. Data and repository safety

- Do not commit raw Olist CSV files or generated local output data.
- Never commit AWS credentials, Kaggle credentials, `.aws/`, `.env` files or Terraform state.
- Do not commit Terraform plans or local `.tfvars` files.
- Use IAM Identity Center or short-lived AWS credentials locally.
- GitHub Actions runs tests and Python compilation checks; it does not require AWS credentials.
- Inspect `git status` before committing or pushing.

## 15. Reference

NIT Calicut Hackathon — Cloud & Data Engineering Track, ChronosLedger problem statement.

Dataset: Olist Brazilian E-Commerce Public Dataset.