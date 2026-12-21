# Release status

Update this document after each verified milestone.

| Milestone | Status | Evidence to attach |
|---|---|---|
| Local Batch 1 / Batch 2 pipeline | Verified locally | `output/reports/*.json` (keep datasets private) |
| Six local pipeline tests | Verified locally | pytest terminal output |
| Three AWS event-handler unit tests | Verified in release-pack environment | pytest terminal output |
| GitHub initial repository | Published | repository URL |
| GitHub workflow / docs / SQL upgrade | Verify current remote | Actions run + tree view |
| Terraform syntax and plan | Pending developer validation | `terraform validate` and reviewed plan |
| AWS S3/SQS/Lambda/DynamoDB | Not deployed | resource console/CLI outputs |
| Glue Iceberg ETL | Not deployed | successful Glue job run |
| Athena serving / pruning | Not deployed | query history and Data scanned |
| Live cloud demo | Not recorded | demo video and screenshots |
