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

module "glue" {
  source = "./modules/glue"

  providers = {
    aws = aws.cloud
  }

  database_name = var.glue_database_name
}

module "managed_flink" {
  source = "./modules/managed-flink"

  providers = {
    aws = aws.cloud
  }

  application_name    = var.flink_application_name
  runtime_environment = var.flink_runtime_environment

  kinesis_stream_arn = module.ingest.kinesis_stream_arn
  bronze_bucket_arn  = module.storage.bucket_arn
  glue_database_arn  = module.glue.database_arn

  code_bucket_arn = var.flink_code_bucket_arn
  code_object_key = var.flink_code_object_key
}

module "redshift" {
  source = "./modules/redshift"

  providers = {
    aws = aws.cloud
  }

  namespace_name = var.redshift_namespace_name
  workgroup_name = var.redshift_workgroup_name
  database_name  = var.redshift_database_name
  admin_username = var.redshift_admin_username

  subnet_ids         = var.redshift_subnet_ids
  security_group_ids = var.redshift_security_group_ids
}