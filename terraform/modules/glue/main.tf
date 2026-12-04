resource "aws_glue_catalog_database" "market_data" {
  name        = var.database_name
  description = var.description

  tags = {
    Project     = "realtime-capstone"
    Environment = "production"
    ManagedBy   = "terraform"
  }
}