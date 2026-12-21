variable "project_name" {
  type        = string
  description = "Lowercase project prefix used for resource names."
  default     = "chronosledger"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,20}$", var.project_name))
    error_message = "project_name must be 3-21 lowercase letters, numbers or hyphens and begin with a letter."
  }
}

variable "aws_region" {
  type        = string
  description = "AWS deployment region."
  default     = "ap-south-1"
}

variable "expected_account_id" {
  type        = string
  description = "12-digit AWS account ID guard. Set this in an uncommitted terraform.tfvars file."
  validation {
    condition     = can(regex("^[0-9]{12}$", var.expected_account_id))
    error_message = "expected_account_id must be exactly 12 digits."
  }
}

variable "bronze_expiration_days" {
  type        = number
  description = "Expire raw bronze objects after the use-case retention period."
  default     = 30
}

variable "lambda_timeout_seconds" {
  type        = number
  description = "SQS registrar Lambda timeout. Queue visibility is configured to six times this value."
  default     = 30
  validation {
    condition     = var.lambda_timeout_seconds >= 3 && var.lambda_timeout_seconds <= 60
    error_message = "Use a timeout between 3 and 60 seconds for the lightweight event registrar."
  }
}

variable "max_receive_count" {
  type        = number
  description = "Receive attempts before SQS redrives a message to the DLQ."
  default     = 5
}

variable "glue_version" {
  type        = string
  description = "AWS Glue version. Glue 5.1 includes Spark 3.5.6, Python 3.11 and Iceberg 1.10.0."
  default     = "5.1"
}

variable "glue_worker_type" {
  type    = string
  default = "G.1X"
}

variable "glue_number_of_workers" {
  type    = number
  default = 2
}

variable "glue_timeout_minutes" {
  type    = number
  default = 30
}

variable "athena_bytes_scanned_cutoff" {
  type        = number
  description = "Per-query Athena scan cutoff in bytes. Default is 1 GiB."
  default     = 1073741824
}
