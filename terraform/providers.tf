provider "aws" {
  region = var.aws_region

  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true

  s3_use_path_style = true

  endpoints {
    kinesis  = var.localstack_endpoint
    s3       = var.localstack_endpoint
    firehose = var.localstack_endpoint
    iam      = var.localstack_endpoint
    sts      = var.localstack_endpoint
  }
}

provider "aws" {
  alias  = "cloud"
  region = var.aws_region
}