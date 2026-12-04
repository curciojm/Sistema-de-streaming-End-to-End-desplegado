output "application_name" {
  value = aws_kinesisanalyticsv2_application.flink.name
}

output "application_arn" {
  value = aws_kinesisanalyticsv2_application.flink.arn
}

output "execution_role_arn" {
  value = aws_iam_role.flink.arn
}