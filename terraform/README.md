# Terraform (Milestone 2)

Terraform infrastructure is intentionally not applied in Milestone 1. We will add and test the AWS resources after the local pipeline passes.

Planned resources:
- S3 lake bucket and lifecycle policy for `bronze/`
- SQS ingestion queue and DLQ
- S3 -> SQS event notification filtered to `bronze/`
- Lambda execution role with least-privilege access
- Lambda event source mapping
- Glue database/catalog and Athena workgroup
- CloudWatch log group and alarms

Before applying Terraform, configure AWS CLI with a least-privilege development identity and set an AWS budget. Never commit credentials or Terraform state.
