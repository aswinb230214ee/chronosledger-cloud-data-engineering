resource "aws_dynamodb_table" "batch_registry" {
  name         = local.table_name
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "batch_id"
  range_key    = "file_key"
  attribute {
    name = "batch_id"
    type = "S"
  }
  attribute {
    name = "file_key"
    type = "S"
  }
  point_in_time_recovery { enabled = false }
  server_side_encryption { enabled = true }
}
