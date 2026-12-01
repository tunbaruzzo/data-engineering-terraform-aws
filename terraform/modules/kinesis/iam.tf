# ============================================================
# IAM - ROL DE EJECUCION DE FIREHOSE
# ============================================================

# Define que servicio AWS puede asumir este rol.
data "aws_iam_policy_document" "firehose_assume_role" {
  statement {
    effect = "Allow"

    principals {
      type        = "Service"
      identifiers = ["firehose.amazonaws.com"]
    }

    actions = ["sts:AssumeRole"]
  }
}

# Crea el rol que utilizara Firehose.
resource "aws_iam_role" "firehose" {
  name = "data-engineering-${var.environment}-firehose-role"

  assume_role_policy = data.aws_iam_policy_document.firehose_assume_role.json

  tags = {
    Project     = "data-engineering"
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}



# ============================================================
# IAM - PERMISOS DE FIREHOSE
# ============================================================

data "aws_iam_policy_document" "firehose_permissions" {

  # Permite leer eventos del Kinesis Data Stream.
  statement {
    sid    = "ReadKinesisStream"
    effect = "Allow"

    actions = [
      "kinesis:DescribeStream",
      "kinesis:DescribeStreamSummary",
      "kinesis:GetShardIterator",
      "kinesis:GetRecords",
      "kinesis:ListShards"
    ]

    resources = [
      aws_kinesis_stream.ingestion.arn
    ]
  }

  # Permite entregar archivos en la zona Bronze de S3.
  statement {
    sid    = "WriteS3Bronze"
    effect = "Allow"

    actions = [
      "s3:PutObject",
      "s3:GetObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts"
    ]

    resources = [
      "${var.data_bucket_arn}/${trim(var.data_prefix, "/")}/*"
    ]
  }

  # Permisos sobre el bucket para las operaciones de Firehose.
  statement {
    sid    = "AccessS3Bucket"
    effect = "Allow"

    actions = [
      "s3:GetBucketLocation",
      "s3:ListBucket",
      "s3:ListBucketMultipartUploads"
    ]

    resources = [
      var.data_bucket_arn
    ]
  }

  # Permite publicar logs en CloudWatch Logs.
  statement {
    sid    = "WriteCloudWatchLogs"
    effect = "Allow"

    actions = [
      "logs:PutLogEvents"
    ]

    resources = [
      aws_cloudwatch_log_stream.firehose.arn
    ]
  }

  # Permisos de lectura KMS solo si el stream usa cifrado KMS.
  dynamic "statement" {
    for_each = var.enable_kinesis_kms ? [1] : []

    content {
      sid    = "DecryptKinesisRecords"
      effect = "Allow"

      actions = ["kms:Decrypt"]

      resources = [data.aws_kms_key.kinesis[0].arn]

      condition {
        test     = "StringEquals"
        variable = "kms:EncryptionContext:aws:kinesis:arn"
        values   = [aws_kinesis_stream.ingestion.arn]
      }
    }
  }
}

# No consultar claves KMS en el entorno que no utiliza cifrado KMS.
data "aws_kms_key" "kinesis" {
  count  = var.enable_kinesis_kms ? 1 : 0
  key_id = aws_kinesis_stream.ingestion.kms_key_id
}

# Asocia la politica de permisos con el rol Firehose.
resource "aws_iam_role_policy" "firehose" {
  name   = "data-engineering-${var.environment}-firehose-policy"
  role   = aws_iam_role.firehose.id
  policy = data.aws_iam_policy_document.firehose_permissions.json
}
