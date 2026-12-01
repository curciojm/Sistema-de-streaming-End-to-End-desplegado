output "kinesis_stream_name" {
  value = aws_kinesis_stream.stock_prices.name
}

output "kinesis_stream_arn" {
  value = aws_kinesis_stream.stock_prices.arn
}

output "kinesis_shard_count" {
  value = aws_kinesis_stream.stock_prices.shard_count
}

output "kinesis_retention_hours" {
  value = aws_kinesis_stream.stock_prices.retention_period
}