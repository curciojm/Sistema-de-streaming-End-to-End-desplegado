variable "application_name" {
  type = string
}

variable "runtime_environment" {
  type    = string
  default = "FLINK-1_20"
}

variable "kinesis_stream_arn" {
  type = string
}

variable "bronze_bucket_arn" {
  type = string
}

variable "glue_database_arn" {
  type = string
}

variable "code_bucket_arn" {
  type = string
}

variable "code_object_key" {
  type = string
}