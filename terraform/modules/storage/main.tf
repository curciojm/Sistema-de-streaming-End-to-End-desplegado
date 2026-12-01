
resource "aws_s3_bucket" "bronze" {
  bucket = var.bucket_name

  tags = {
    Project     = "realtime-capstone"
    Environment = "local"
    Layer       = "bronze"
    ManagedBy   = "terraform"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "bronze" {
  bucket = aws_s3_bucket.bronze.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}
