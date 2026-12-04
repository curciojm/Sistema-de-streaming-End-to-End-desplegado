
variable "aws_region" {
  description = "AWS region"
  type        = string
  default     = "us-east-2"
}

variable "localstack_endpoint" {
  description = "LocalStack Gateway endpoint"
  type        = string
  default     = "http://localhost:4566"
}

variable "bucket_name" {
  description = "Bronze S3 bucket name"
  type        = string
  default     = "stock-lakehouse-bronze"
}

variable "kinesis_stream_name" {
  description = "Kinesis stream name"
  type        = string
  default     = "stock-prices-stream"
}

variable "kinesis_shard_count" {
  description = "Number of Kinesis shards"
  type        = number
  default     = 2
}

variable "kinesis_retention_hours" {
  description = "Kinesis retention period"
  type        = number
  default     = 48
}

variable "glue_database_name" {
  description = "AWS Glue Data Catalog database"
  type        = string
  default     = "market_data"
}

variable "flink_application_name" {
  description = "AWS Managed Flink application name"
  type        = string
  default     = "stock-lakehouse-flink"
}

variable "flink_runtime_environment" {
  description = "Managed Flink runtime environment"
  type        = string
  default     = "FLINK-1_20"
}

variable "flink_code_bucket_arn" {
  description = "S3 bucket ARN containing the Flink application JAR"
  type        = string
  default     = "arn:aws:s3:::stock-lakehouse-artifacts"
}

variable "flink_code_object_key" {
  description = "S3 object key for the Flink application JAR"
  type        = string
  default     = "flink/stock-lakehouse-job.jar"
}

variable "redshift_namespace_name" {
  type    = string
  default = "stock-analytics"
}

variable "redshift_workgroup_name" {
  type    = string
  default = "stock-analytics-workgroup"
}

variable "redshift_database_name" {
  type    = string
  default = "stock_analytics"
}

variable "redshift_admin_username" {
  type    = string
  default = "admin"
}

variable "redshift_subnet_ids" {
  description = "Subnet IDs for the Redshift Serverless workgroup"
  type        = list(string)
  default     = []
}

variable "redshift_security_group_ids" {
  description = "Security group IDs for the Redshift Serverless workgroup"
  type        = list(string)
  default     = []
}