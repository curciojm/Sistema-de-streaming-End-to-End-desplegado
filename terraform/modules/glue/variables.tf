variable "database_name" {
  description = "Name of the AWS Glue Data Catalog database"
  type        = string
  default     = "market_data"
}

variable "description" {
  description = "Description of the Glue Data Catalog database"
  type        = string
  default     = "Catalog database for real-time stock market data"
}