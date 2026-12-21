# ChronosLedger — Event-Driven Order Reconciliation & SLA Lakehouse

A beginner-friendly implementation of the NIT Calicut Cloud & Data Engineering use case.

## Current milestone: local pipeline
This starter implements:
- deterministic Batch 1 / Batch 2 generation from the four Olist CSV files
- delayed payments, replayed duplicate payments, synthetic orphan payments and invalid rows
- row-level quarantine with `error_reason`
- natural-key deduplication
- order/payment reconciliation and delivery SLA calculations
- state/month KPI and payment-method aggregate outputs
- automated tests

AWS deployment (S3, SQS, Lambda, Glue, Athena, Terraform and GitHub OIDC) is the next milestone. Do not claim AWS deployment until those resources have actually been provisioned and tested.

## 1. Requirements
- Python 3.10 or newer
- Git
- Olist Brazilian E-Commerce dataset: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

Download and extract the dataset. Put these four files in `data/raw/`:
- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_customers_dataset.csv`

Do not commit the CSV dataset to GitHub.

## 2. Setup (Windows PowerShell)
```powershell
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

If PowerShell blocks activation, run:
```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
```

## 3. Generate the two incremental batches
```powershell
python scripts/prepare_batches.py --input-dir data/raw --output-dir data/batches
```

The script uses a fixed random seed so the batches are reproducible. Batch 1 contains all orders, items and customers plus 90% of payments. Batch 2 contains the delayed 10%, a 5% replay of Batch 1 payments, synthetic orphan payments and injected invalid rows.

## 4. Run the pipeline
```powershell
python scripts/run_pipeline.py --batch-dir data/batches/batch_1 --output-dir output
python scripts/run_pipeline.py --batch-dir data/batches/batch_2 --output-dir output
```

Run Batch 2 a second time to test idempotency:
```powershell
python scripts/run_pipeline.py --batch-dir data/batches/batch_2 --output-dir output
```

Outputs:
```text
output/
  silver/                  # deduplicated Parquet tables
  quarantine/              # invalid rows with error_reason
  gold/
    fact_order_reconciliation/
    agg_state_monthly_kpis/
    payment_method_breakdown/
  reports/                 # JSON processing metrics
```

The Parquet writer uses Hive-style `purchase_year` and `purchase_month` partitions for order-based tables. Tables are rewritten deterministically in this local starter to provide safe repeatable results. This is not a concurrent multi-writer transaction system; AWS production implementation will use an appropriate transactional/upsert design.

## 5. Run tests
```powershell
pytest -q
```

## 6. Important interpretation
- `ORPHAN_PAYMENT` means a valid payment whose `order_id` is absent from the orders table.
- Invalid rows are quarantined and are not included in clean silver tables.
- The use case asks for a fact table with one row per order, while also classifying orphan payments. This implementation includes orphan-only rows in the fact output so they remain visible; such rows have no order attributes.
- A missing payment is treated as `UNPAID_PENDING`.
- Reconciliation aggregates items and payments separately before joining, preventing many-to-many total inflation.
- Unique customers use `customer_unique_id`, not per-order `customer_id`.

## 7. GitHub safety
Never commit:
- AWS access keys or secret keys
- `.env` files
- Kaggle API credentials
- raw Olist CSV files
- Terraform state files
