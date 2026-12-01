module "ingest" {
  source = "./modules/ingest"

  kinesis_stream_name     = var.kinesis_stream_name
  kinesis_shard_count     = var.kinesis_shard_count
  kinesis_retention_hours = var.kinesis_retention_hours
}

module "storage" {
  source = "./modules/storage"

  bucket_name = var.bucket_name
}

module "firehose" {
  source = "./modules/firehose"

  kinesis_stream_arn   = module.ingest.kinesis_stream_arn
  bucket_arn           = module.storage.bucket_arn
  delivery_stream_name = "stock-prices-firehose"
}