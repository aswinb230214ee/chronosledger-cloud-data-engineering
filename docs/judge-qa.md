# Judge Q&A preparation

**Why SQS between S3 and Lambda?** It decouples producers from consumers, buffers events and provides retry/DLQ handling. S3 notifications can be duplicated and delivered at least once, so the consumer must be idempotent.

**How do you prevent partial-batch processing?** The uploader publishes a completion manifest after all CSV objects. Lambda records files in DynamoDB and starts Glue only when every manifest-declared object is registered.

**How do you prevent duplicate revenue?** Natural keys are used for each silver dataset. Iceberg `MERGE INTO` updates existing keys and inserts new keys rather than blindly appending a replayed payment.

**Why pre-aggregate items and payments separately?** Joining raw item rows directly to raw payment rows can form a many-to-many result and multiply totals. Aggregate each side by order ID before joining.

**How do delayed payments change status?** Each completed batch recomputes the fact snapshot from current silver tables. Previously unpaid orders transition to MATCHED or AMOUNT_MISMATCH when new payment rows arrive.

**How are orphan payments handled?** Valid payments whose order ID is absent from the order table are retained as ORPHAN_PAYMENT rows so they can be investigated.

**How do you calculate late delivery?** Compare delivered customer date with estimated delivery date. If required dates are missing, SLA fields remain NULL.

**How do you demonstrate partition pruning?** Run an unfiltered gold query and a query filtered by purchase_year and purchase_month, then compare Athena Data scanned values.

**What is deployed today?** Answer from the actual evidence: local pipeline and CI are verified; cloud items are only called deployed after successful AWS runs are captured.
