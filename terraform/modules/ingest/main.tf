resource "aws_kinesis_stream" "stock_prices" {
  name             = var.kinesis_stream_name
  shard_count      = var.kinesis_shard_count
  retention_period = var.kinesis_retention_hours

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }

  tags = {
    Project     = "realtime-capstone"
    Environment = "local"
    ManagedBy   = "terraform"
  }
}