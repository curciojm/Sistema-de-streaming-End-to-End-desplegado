output "kinesis_stream_name" {
  value = module.ingest.kinesis_stream_name
}

output "kinesis_stream_arn" {
  value = module.ingest.kinesis_stream_arn
}

output "shard_count" {
  value = module.ingest.kinesis_shard_count
}

output "retention_hours" {
  value = module.ingest.kinesis_retention_hours
}

output "firehose_delivery_stream_name" {
  value = module.firehose.delivery_stream_name
}

output "firehose_delivery_stream_arn" {
  value = module.firehose.delivery_stream_arn
}