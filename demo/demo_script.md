# ChronosLedger demo script (target: 5–7 minutes)

1. Show the architecture and Terraform resources.
2. Upload/run Batch 1. Show `UNPAID_PENDING` records.
3. Run Batch 2. Show those orders transitioning to `MATCHED` or `AMOUNT_MISMATCH`.
4. Replay Batch 2. Show unchanged silver natural-key counts and gold totals.
5. Show quarantine files and their `error_reason`.
6. Show a deliberately malformed event reaching the SQS DLQ (after AWS milestone).
7. Run Athena full-scan and month-filtered queries; show bytes scanned.

Only demonstrate results that you have actually run. Replace this checklist with real screenshots after deployment.
