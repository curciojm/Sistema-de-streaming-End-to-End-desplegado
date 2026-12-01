# Rol que Firehose asume para acceder a Kinesis y S3.
resource "aws_iam_role" "firehose" {
  name = "${var.delivery_stream_name}-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Service = "firehose.amazonaws.com"
      }
      Action = "sts:AssumeRole"
    }]
  })

  tags = {
    Project     = "realtime-capstone"
    Environment = "local"
    ManagedBy   = "terraform"
  }
}

# Permisos mínimos para leer el stream y escribir en S3.
resource "aws_iam_role_policy" "firehose" {
  name = "${var.delivery_stream_name}-policy"
  role = aws_iam_role.firehose.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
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
        Effect = "Allow"
        Action = [
          "s3:GetBucketLocation",
          "s3:ListBucket",
          "s3:ListBucketMultipartUploads"
        ]
        Resource = var.bucket_arn
      },
      {
        Effect = "Allow"
        Action = [
          "s3:AbortMultipartUpload",
          "s3:GetObject",
          "s3:PutObject"
        ]
        Resource = "${var.bucket_arn}/*"
      }
    ]
  })
}

# Kinesis -> Firehose -> S3 Bronze.
resource "aws_kinesis_firehose_delivery_stream" "bronze" {
  name        = var.delivery_stream_name
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = var.kinesis_stream_arn
    role_arn           = aws_iam_role.firehose.arn
  }

  extended_s3_configuration {
    role_arn   = aws_iam_role.firehose.arn
    bucket_arn = var.bucket_arn

    prefix              = "raw/!{timestamp:yyyy/MM/dd}/"
    error_output_prefix = "errors/!{firehose:error-output-type}/"

    buffering_size     = 1
    buffering_interval = 60
    compression_format = "UNCOMPRESSED"
  }

  tags = {
    Project     = "realtime-capstone"
    Environment = "local"
    ManagedBy   = "terraform"
  }

  depends_on = [
    aws_iam_role_policy.firehose
  ]
}