# ============================================================
# PROVIDER EXCLUSIVO DEL LABORATORIO LOCALSTACK
# ============================================================
terraform {
  required_version = ">= 1.16.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

# Credenciales ficticias, nunca credenciales de AWS real.
# Los endpoints explicitos protegen tambien las validaciones
# fuera de tflocal. Para el despliegue se utilizara tflocal
# con AWS_ENDPOINT_URL apuntando al mismo laboratorio.
provider "aws" {
  region                      = var.aws_region
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true

  endpoints {
    cloudwatch     = var.localstack_endpoint
    cloudwatchlogs = var.localstack_endpoint
    ec2            = var.localstack_endpoint
    firehose       = var.localstack_endpoint
    iam            = var.localstack_endpoint
    kinesis        = var.localstack_endpoint
    s3             = var.localstack_endpoint
    sts            = var.localstack_endpoint
  }
}
