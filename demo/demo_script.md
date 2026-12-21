# ChronosLedger Local Demo Script (5–7 minutes)

> This script demonstrates the local Python implementation. It does not demonstrate live AWS resources. Only describe AWS components as deployed if they have actually been provisioned and tested.

## Before the demo

1. Download the four Olist CSV files into `data/raw/` (do not include them in Git).
2. Install dependencies using the README instructions.
3. Generate batches with `scripts/prepare_batches.py`.
4. Clear or archive the previous `output/` directory before a fresh demonstration so results are reproducible.

## Live sequence

1. **Introduce the problem (30–45 sec).** Orders, items, customers and payments arrive separately. Payments can be late, duplicated or invalid.
2. **Show the repository (30 sec).** Explain `scripts/`, `src/`, `tests/`, `sql/` and `docs/`.
3. **Generate incremental batches (45 sec).** Run `scripts/prepare_batches.py` and show the Batch 1 / Batch 2 record counts.
4. **Run Batch 1 (45 sec).** Run the pipeline and inspect `output/reports/batch_1_metrics.json`. Highlight `UNPAID_PENDING` orders.
5. **Run Batch 2 (60 sec).** Run the second batch and show delayed payments changing reconciliation status, plus orphan payment and quarantine counts.
6. **Show transition audit (45 sec).** Run `scripts/build_transition_audit.py` and open `order_status_transitions.csv`.
7. **Prove idempotency (45 sec).** Replay Batch 2 and compare final silver counts and gold totals. Explain that local persistence uses deterministic rewrites and is not a concurrent transactional table format.
8. **Show automated tests (30 sec).** Run `python -m pytest -v` and show the passing test summary.
9. **Close with analytics and cloud design (45 sec).** Explain the Athena SQL templates and the proposed AWS event-driven architecture, clearly distinguishing planned cloud components from locally tested components.

## Evidence to capture

- Batch 1 and Batch 2 metrics JSON.
- Transition summary JSON and transition CSV.
- Quarantine sample with `error_reason`.
- Parquet verification output.
- Pytest output.
- GitHub Actions successful run.
- Architecture diagram.

Remove or blur account identifiers, email addresses, credentials, and other personal information from screenshots.
