# Presentation speaker notes

Use these notes with `ChronosLedger_Cloud_Release_Presentation.pptx`. Keep the language natural; explain the flow rather than reading every bullet.

## Slide 1 — Title
“ChronosLedger is an event-driven order reconciliation and SLA lakehouse. It addresses delayed payments, duplicate deliveries, invalid rows and delivery performance using a cloud data engineering architecture.”

## Slide 2 — Business problem
“E-commerce systems emit orders, line items, customers and payments through different services. Their updates do not always arrive together. If we append blindly, duplicates can inflate totals; if we drop invalid data, we lose auditability. We need a decoupled pipeline with explicit quality and reconciliation rules.”

## Slide 3 — Architecture
“The uploader sends source batches to S3 bronze. S3 object events go to SQS, and Lambda registers each object in DynamoDB. The uploader sends a completion manifest after the CSV objects. Lambda checks that every expected file has arrived before it starts Glue. Glue validates and merges data into Iceberg silver and gold tables. Athena serves the analytics. Repeated failures go to the DLQ.”

## Slide 4 — Batch simulation
“Batch 1 contains all orders, items and customers and 90 percent of payments. Batch 2 brings the delayed 10 percent, a replay of existing payment rows, orphan payments and injected invalid rows. The manifest ensures a batch is not processed while files are still arriving.”

## Slide 5 — Quality and idempotency
“We validate primary keys, financial values and timestamps. Invalid rows are stored in quarantine with an error_reason. Valid rows are deduplicated by natural keys: order_id; order_id plus order_item_id; order_id plus payment_sequential; and customer_id. In the AWS design, Iceberg MERGE supports transactional upserts rather than append-only writes.”

## Slide 6 — Reconciliation
“We aggregate items and payments separately by order_id before joining, avoiding many-to-many multiplication. We classify each result as MATCHED, UNPAID_PENDING, AMOUNT_MISMATCH or ORPHAN_PAYMENT. The fact snapshot is recalculated after each completed batch, so delayed payment arrivals update previous states.”

## Slide 7 — Results
“These are measured local results from the Olist run. After Batch 1, 9,639 orders were unpaid pending. After Batch 2, only four remained pending, so 9,635 were resolved. The transition audit shows 9,513 becoming matched and 122 becoming mismatched. We also identified 1,039 orphan payments and quarantined 8,308 Batch 2 rows.”

## Slide 8 — SLA and analytics
“We calculate late delivery by comparing customer delivery date against estimated delivery date. Missing delivery dates remain NULL. Monthly KPIs are grouped by purchase year, purchase month and customer state, with distinct customer_unique_id counts. The payment-method breakdown exposes transaction count and total value by method.”

## Slide 9 — AWS implementation
“This is the target deployment code. S3 is private and encrypted, bronze objects expire after 30 days, the queue has a DLQ, the Lambda role has scoped permissions, and Athena has a query scan cutoff. The AWS deployment must only be claimed as complete after a successful live run is captured.”

## Slide 10 — Engineering quality
“The local test suite has six passing tests. The AWS event registrar release adds three focused tests for S3 event parsing, key validation and manifest validation. GitHub Actions runs tests without needing AWS credentials. Terraform is the infrastructure source of truth.”

## Slide 11 — Demo sequence
“First show the infrastructure and configuration. Run Batch 1 and show pending orders. Run Batch 2 and show the transition. Replay the data using a new batch ID and show stable totals. Then show quarantine, DLQ, Athena KPIs and the bytes-scanned comparison. If the cloud deployment is not yet validated, use the local fallback and describe AWS as the target design.”

## Slide 12 — Closing
“ChronosLedger is designed to make incremental e-commerce data reliable: ingest asynchronously, preserve invalid rows, deduplicate safely, reconcile financial state and serve cost-aware analytics.”
