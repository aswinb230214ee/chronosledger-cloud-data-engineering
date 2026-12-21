# AWS deployment runbook (review before use)

## Important cost and approval gate

The target AWS account is on the **Paid account plan** and has a reported active promotional credit balance. AWS applies credits only to eligible charges; credits can expire or be exhausted. Glue ETL and Athena queries can incur charges. Budgets are notifications, not hard spending caps.

Before any resource creation, have the adult responsible for the account/billing review the AWS Pricing Calculator estimate, credit applicability and this Terraform plan, and explicitly approve deployment. Do not run `terraform apply` without that review. `terraform plan` is a preview; it does not create the planned resources.

AWS credit documentation: https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/useconsolidatedbilling-credits.html

## Prerequisites

- Terraform 1.9+
- AWS CLI v2
- Python 3.12+ locally
- IAM Identity Center profile `chronosledger-deploy` assigned to the project account
- Region set to `ap-south-1`
- The parent project repository and the files in this release pack merged into it

## 1. Authenticate and confirm account

PowerShell:

```powershell
aws sso login --profile chronosledger-deploy
$env:AWS_PROFILE = "chronosledger-deploy"
$env:AWS_REGION = "ap-south-1"
aws sts get-caller-identity
```

Confirm that the account ID is the intended New Project account before proceeding.

## 2. Package Lambda

From the repository root:

```powershell
.\.venv\Scripts\python.exe scripts/package_lambda.py
```

This creates `build/ingest_handler.zip`. The Lambda uses the AWS-provided boto3 runtime; its package only contains the handler.

## 3. Configure Terraform locally

```powershell
Copy-Item terraform/terraform.tfvars.example terraform/terraform.tfvars
```

Edit `terraform/terraform.tfvars` and set `expected_account_id` to the 12-digit New Project account ID. The file is ignored by Git.

```powershell
terraform -chdir=terraform init
terraform -chdir=terraform fmt -check -recursive
terraform -chdir=terraform validate
terraform -chdir=terraform plan -out chronosledger.tfplan
```

Review every resource in the plan. Expected resources include S3, SQS, DynamoDB, Lambda, Glue, Athena, IAM roles/policies, CloudWatch logs and an alarm. If the plan references another account or unrelated resources, stop.

## 4. Approval gate — resource creation

Only after the adult billing owner has reviewed the plan and expected charges, run:

```powershell
terraform -chdir=terraform apply chronosledger.tfplan
```

Do not paste credentials, SSO authorization codes or Terraform state into chat or GitHub.

## 5. Read outputs

```powershell
terraform -chdir=terraform output
```

Record `lake_bucket_name` and `glue_job_name` for the demo. These are resource identifiers, not secrets.

## 6. Upload Batch 1 (dry run first)

```powershell
.\.venv\Scripts\python.exe scripts/upload_batch_to_s3.py --batch-dir data/batches/batch_1 --batch-id batch_1 --bucket <BUCKET_NAME>
```

The default is dry-run. Only after approval, add `--upload`:

```powershell
.\.venv\Scripts\python.exe scripts/upload_batch_to_s3.py --batch-dir data/batches/batch_1 --batch-id batch_1 --bucket <BUCKET_NAME> --upload
```

Wait for DynamoDB control item `job_status=SUCCEEDED` and inspect the Glue run. Then upload Batch 2 using the same pattern. For an idempotency replay, upload the *same Batch 2 contents* under a new unique batch ID (for example `batch_2_replay_1`) so the registry can treat it as a new processing attempt while Iceberg natural-key MERGE prevents duplicate rows.

## 7. Athena

Open Athena in `ap-south-1`, select workgroup `chronosledger-analytics`, database `chronosledger`, and run the SQL in `sql/`. The workgroup enforces an output location and a per-query scanned-bytes cutoff.

## 8. Cleanup after the demo

First preserve any screenshots/results needed for the submission. Review all resource identifiers. The S3 bucket is intentionally `force_destroy=false`.

If the data is no longer needed and the billing owner approves deletion, empty the bucket, then destroy the stack:

```powershell
aws s3 rm s3://<BUCKET_NAME> --recursive
terraform -chdir=terraform destroy
```

Do not run cleanup if data must be retained. Verify in the AWS Console that Glue job runs stopped and no project resources remain. Check Billing/Cost Explorer after usage is finalized.
