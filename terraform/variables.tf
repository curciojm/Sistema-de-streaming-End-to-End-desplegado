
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