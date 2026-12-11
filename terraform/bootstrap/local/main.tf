# Bootstrap independiente del laboratorio. Su propio estado es local.
# No reutiliza ni modifica el estado del bootstrap AWS.
terraform {
  required_version = ">= 1.16.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  backend "local" {}
}

variable "aws_region" {
  description = "Region emulada por LocalStack"
  type        = string
  default     = "us-east-1"
}

variable "state_bucket_name" {
  description = "Bucket de estado exclusivo del laboratorio (distinto del bucket de datos)"
  type        = string
  default     = "data-engineering-tfstate-local"
}

variable "localstack_endpoint" {
  description = "Endpoint HTTP de LocalStack accesible desde el host"
  type        = string
  default     = "http://127.0.0.1:4566"
  nullable    = false

  validation {
    condition     = can(regex("^http://127\\.0\\.0\\.1:[0-9]{1,5}$", var.localstack_endpoint))
    error_message = "El endpoint debe ser HTTP y usar exclusivamente 127.0.0.1 con un puerto explicito."
  }
}

# Endpoint deliberadamente restringido al laboratorio de este proyecto.
provider "aws" {
  region                      = var.aws_region
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true

  endpoints {
    s3  = var.localstack_endpoint
    sts = var.localstack_endpoint
  }
}

resource "aws_s3_bucket" "terraform_state" {
  bucket = var.state_bucket_name

  tags = {
    Project     = "data-engineering"
    Environment = "local"
    Purpose     = "terraform-state"
  }
}

resource "aws_s3_bucket_versioning" "terraform_state" {
  bucket = aws_s3_bucket.terraform_state.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "terraform_state" {
  bucket = aws_s3_bucket.terraform_state.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "terraform_state" {
  bucket = aws_s3_bucket.terraform_state.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

output "terraform_state_bucket" {
  description = "Bucket S3 del estado remoto del entorno local"
  value       = aws_s3_bucket.terraform_state.bucket
}
