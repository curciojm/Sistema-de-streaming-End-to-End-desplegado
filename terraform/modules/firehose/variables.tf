variable "kinesis_stream_arn" {
  description = "ARN del stream de Kinesis que consume Firehose"
  type        = string
}

variable "bucket_arn" {
  description = "ARN del bucket S3 de destino"
  type        = string
}

variable "delivery_stream_name" {
  description = "Nombre del delivery stream de Firehose"
  type        = string
}