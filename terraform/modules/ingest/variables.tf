variable "kinesis_stream_name" {
  description = "Kinesis Data Stream name"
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