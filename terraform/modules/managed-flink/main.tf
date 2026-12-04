resource "aws_iam_role" "flink" {
  name = "${var.application_name}-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Service = "kinesisanalytics.amazonaws.com"
      }
      Action = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "flink" {
  name = "${var.application_name}-access-policy"
  role = aws_iam_role.flink.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "ReadKinesisStream"
        Effect = "Allow"
        Action = [
          "kinesis:DescribeStream",
          "kinesis:DescribeStreamSummary",
          "kinesis:GetRecords",
          "kinesis:GetShardIterator",
          "kinesis:ListShards"
        ]
        Resource = var.kinesis_stream_arn
      },
      {
        Sid    = "AccessLakehouseBucket"
        Effect = "Allow"
        Action = [
          "s3:ListBucket"
        ]
        Resource = var.bronze_bucket_arn
      },
      {
        Sid    = "ReadWriteLakehouseObjects"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject"
        ]
        Resource = "${var.bronze_bucket_arn}/*"
      },
      {
        Sid    = "ReadApplicationArtifact"
        Effect = "Allow"
        Action = [
          "s3:GetObject"
        ]
        Resource = "${var.code_bucket_arn}/*"
      },
      {
        Sid    = "GlueCatalogAccess"
        Effect = "Allow"
        Action = [
          "glue:GetDatabase",
          "glue:GetDatabases",
          "glue:GetTable",
          "glue:GetTables",
          "glue:CreateTable",
          "glue:UpdateTable",
          "glue:GetPartition",
          "glue:GetPartitions",
          "glue:CreatePartition",
          "glue:BatchCreatePartition",
          "glue:UpdatePartition"
        ]
        Resource = [
          var.glue_database_arn,
          "${var.glue_database_arn}/*",
          "arn:aws:glue:*:*:catalog"
        ]
      }
    ]
  })
}

resource "aws_kinesisanalyticsv2_application" "flink" {
  name                   = var.application_name
  runtime_environment    = var.runtime_environment
  service_execution_role = aws_iam_role.flink.arn
  application_mode       = "STREAMING"
  start_application      = false

  application_configuration {
    application_code_configuration {
      code_content {
        s3_content_location {
          bucket_arn = var.code_bucket_arn
          file_key   = var.code_object_key
        }
      }

      code_content_type = "ZIPFILE"
    }
  }

  tags = {
    Project   = "realtime-capstone"
    ManagedBy = "terraform"
  }
}