
# ============================================================
# IAM - AMAZON REDSHIFT SERVERLESS
# PRE-ENTREGA 06 - DATA ENGINEERING
# ============================================================

# ============================================================
# 1. ARN DINAMICOS DE GLUE DATA CATALOG
# ============================================================

locals {

  glue_catalog_arn = "arn:aws:glue:${var.aws_region}:${var.aws_account_id}:catalog"

  glue_tables_arn = "arn:aws:glue:${var.aws_region}:${var.aws_account_id}:table/${var.glue_database_name}/*"

}


# ============================================================
# 2. POLITICA DE CONFIANZA
# ============================================================

# Permitir que Amazon Redshift y Redshift Serverless
# asuman exclusivamente el rol de ejecucion.

data "aws_iam_policy_document" "redshift_assume_role" {

  statement {

    sid     = "RedshiftAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {

      type = "Service"

      identifiers = [
        "redshift.amazonaws.com",
        "redshift-serverless.amazonaws.com"
      ]

    }

  }

}


# ============================================================
# 3. ROL IAM DE REDSHIFT
# ============================================================

resource "aws_iam_role" "redshift" {

  name = "data-engineering-${var.environment}-redshift-role"

  assume_role_policy = data.aws_iam_policy_document.redshift_assume_role.json

  tags = {
    Project     = "data-engineering"
    Environment = var.environment
    ManagedBy   = "terraform"
  }

}


# ============================================================
# 4. POLITICA DE MINIMO PRIVILEGIO
# ============================================================

data "aws_iam_policy_document" "redshift_access" {

  # ----------------------------------------------------------
  # KINESIS - LECTURA DEL STREAM AUTORIZADO
  # ----------------------------------------------------------

  statement {

    sid    = "KinesisStreamRead"
    effect = "Allow"

    actions = [
      "kinesis:DescribeStream",
      "kinesis:DescribeStreamSummary",
      "kinesis:GetRecords",
      "kinesis:GetShardIterator",
      "kinesis:ListShards"
    ]

    resources = [
      var.kinesis_stream_arn
    ]

  }


  # ----------------------------------------------------------
  # KINESIS - DESCUBRIMIENTO DE STREAMS
  # ----------------------------------------------------------

  # ListStreams no admite permisos restringidos
  # a un ARN de stream individual.
  #
  # El comodin se limita exclusivamente a esta accion.

  statement {

    sid    = "KinesisListStreams"
    effect = "Allow"

    actions = [
      "kinesis:ListStreams"
    ]

    resources = ["*"]

  }


  # ----------------------------------------------------------
  # GLUE DATA CATALOG - LECTURA DE METADATOS
  # ----------------------------------------------------------

  # Restringir los permisos al catalogo correspondiente,
  # la base Lakehouse y sus tablas.
  #
  # No se conceden permisos de creacion, modificacion
  # ni eliminacion de objetos del catalogo.

  statement {

    sid    = "GlueCatalogRead"
    effect = "Allow"

    actions = [
      "glue:GetDatabase",
      "glue:GetDatabases",
      "glue:GetTable",
      "glue:GetTables",
      "glue:GetPartition",
      "glue:GetPartitions",
      "glue:BatchGetPartition"
    ]

    resources = [
      local.glue_catalog_arn,
      var.glue_database_arn,
      local.glue_tables_arn
    ]

  }


  # ----------------------------------------------------------
  # KMS - DESCIFRADO OPCIONAL
  # ----------------------------------------------------------

  # El stream actual utiliza alias/aws/kinesis.
  #
  # Si en el futuro se utiliza una clave administrada
  # por el cliente, habilitar el permiso sobre su ARN.

  dynamic "statement" {

    for_each = var.kinesis_kms_key_arn == null ? [] : [
      var.kinesis_kms_key_arn
    ]

    content {

      sid    = "KinesisKMSDecrypt"
      effect = "Allow"

      actions = [
        "kms:Decrypt"
      ]

      resources = [
        statement.value
      ]

    }

  }

}


# ============================================================
# 5. ASOCIACION DE LA POLITICA AL ROL
# ============================================================

resource "aws_iam_role_policy" "redshift_access" {

  name = "data-engineering-${var.environment}-redshift-access"

  role = aws_iam_role.redshift.id

  policy = data.aws_iam_policy_document.redshift_access.json

}
