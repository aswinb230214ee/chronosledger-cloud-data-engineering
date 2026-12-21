provider "aws" {
  region              = var.aws_region
  allowed_account_ids = [var.expected_account_id]
  default_tags {
    tags = {
      Project     = "ChronosLedger"
      Environment = "hackathon-demo"
      ManagedBy   = "Terraform"
    }
  }
}

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

resource "random_id" "suffix" {
  byte_length = 4
}

locals {
  name_prefix = var.project_name
  bucket_name = "${var.project_name}-${data.aws_caller_identity.current.account_id}-${random_id.suffix.hex}"
  database    = "chronosledger"
  lambda_name = "${var.project_name}-ingest-router"
  glue_name   = "${var.project_name}-incremental-etl"
  table_name  = "${var.project_name}-batch-registry"
}
