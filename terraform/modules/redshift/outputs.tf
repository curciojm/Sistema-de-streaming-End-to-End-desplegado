output "namespace_name" {
  value = aws_redshiftserverless_namespace.analytics.namespace_name
}

output "namespace_arn" {
  value = aws_redshiftserverless_namespace.analytics.arn
}

output "workgroup_name" {
  value = aws_redshiftserverless_workgroup.analytics.workgroup_name
}

output "workgroup_endpoint" {
  value = aws_redshiftserverless_workgroup.analytics.endpoint[0].address
}

output "admin_password_secret_arn" {
  value = aws_redshiftserverless_namespace.analytics.admin_password_secret_arn
}