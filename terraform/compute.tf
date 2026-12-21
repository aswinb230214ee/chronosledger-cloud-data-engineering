resource "aws_cloudwatch_log_group" "lambda" {
  name              = "/aws/lambda/${local.lambda_name}"
  retention_in_days = 14
}

resource "aws_lambda_function" "registrar" {
  function_name                  = local.lambda_name
  role                           = aws_iam_role.lambda.arn
  handler                        = "handler.lambda_handler"
  runtime                        = "python3.12"
  filename                       = "${path.module}/../build/ingest_handler.zip"
  source_code_hash               = filebase64sha256("${path.module}/../build/ingest_handler.zip")
  timeout                        = var.lambda_timeout_seconds
  memory_size                    = 256
  reserved_concurrent_executions = 2
  environment {
    variables = {
      BATCH_TABLE   = aws_dynamodb_table.batch_registry.name
      GLUE_JOB_NAME = aws_glue_job.etl.name
      GLUE_DATABASE = local.database
    }
  }
  depends_on = [aws_iam_role_policy.lambda, aws_cloudwatch_log_group.lambda]
}

resource "aws_lambda_event_source_mapping" "sqs" {
  event_source_arn        = aws_sqs_queue.ingestion.arn
  function_name           = aws_lambda_function.registrar.arn
  batch_size              = 1
  function_response_types = ["ReportBatchItemFailures"]
  enabled                 = true
  depends_on              = [aws_iam_role_policy.lambda]
}
