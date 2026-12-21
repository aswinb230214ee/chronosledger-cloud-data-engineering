# Technical Decisions and Limitations

1. **Separate pre-aggregation:** Items are summed by `order_id` and payments are summed by `order_id` before either aggregate is joined to orders. This avoids multiplication from many-to-many joins.
2. **Natural-key deduplication:** Orders use `order_id`; items use (`order_id`, `order_item_id`); payments use (`order_id`, `payment_sequential`); customers use `customer_id`.
3. **Visible invalid records:** Invalid records are written to quarantine with an `error_reason` rather than silently discarded.
4. **Orphan visibility:** Valid payments with no matching order are represented in the reconciliation fact output. They are excluded from monthly order KPIs because they are not actual orders.
5. **Local idempotency scope:** The local pipeline deduplicates and rewrites deterministic Parquet outputs. It is not a transactional, concurrent multi-writer storage engine. A cloud implementation must use transactional merges or safe partition replacement with coordination and retry controls.
6. **Batch completion:** A cloud event-driven implementation must track expected and successfully processed files before launching reconciliation. Individual S3 object notifications do not prove a complete batch.
7. **Cloud status:** AWS infrastructure is a target architecture only until resources have been deployed and tested.
