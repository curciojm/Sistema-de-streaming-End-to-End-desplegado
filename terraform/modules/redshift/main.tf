resource "aws_redshiftserverless_namespace" "analytics" {
  namespace_name        = var.namespace_name
  db_name               = var.database_name
  admin_username        = var.admin_username
  manage_admin_password = true

  log_exports = [
    "userlog",
    "connectionlog",
    "useractivitylog"
  ]

  tags = {
    Project     = "realtime-capstone"
    Environment = "production"
    ManagedBy   = "terraform"
  }
}

resource "aws_redshiftserverless_workgroup" "analytics" {
  namespace_name = aws_redshiftserverless_namespace.analytics.namespace_name
  workgroup_name = var.workgroup_name

  subnet_ids         = var.subnet_ids
  security_group_ids = var.security_group_ids

  publicly_accessible  = false
  enhanced_vpc_routing = true

  tags = {
    Project     = "realtime-capstone"
    Environment = "production"
    ManagedBy   = "terraform"
  }
}