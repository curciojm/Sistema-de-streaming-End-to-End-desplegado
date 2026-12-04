output "database_name" {
  description = "Glue Catalog database name"
  value       = aws_glue_catalog_database.market_data.name
}

output "database_arn" {
  description = "Glue Catalog database ARN"
  value       = aws_glue_catalog_database.market_data.arn
}

output "catalog_id" {
  description = "AWS account ID owning the Glue catalog"
  value       = aws_glue_catalog_database.market_data.catalog_id
}