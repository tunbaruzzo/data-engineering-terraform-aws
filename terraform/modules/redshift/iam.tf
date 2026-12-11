
# ============================================================
# IAM - AMAZON REDSHIFT SERVERLESS
# PRE-ENTREGA 06 - DATA ENGINEERING
# ============================================================

# ============================================================
# 1. ALCANCE DEL ROL (CAPSTONE 1.4.C, F06-01)
# ============================================================

# El rol se limita a Streaming Ingestion desde Kinesis.
#
# Se retiraron los permisos de lectura de AWS Glue: ningun SQL
# de Redshift del proyecto consulta el catalogo (no hay esquema
# externo de Glue/Spectrum ni lectura de S3). La consulta del
# Lakehouse Iceberg en AWS corresponde a Athena
# (environments/dev/athena_query_iam.tf), equivalente a DuckDB
# en el laboratorio local.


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
  # Service Authorization Reference (Kinesis Data Streams):
  # la accion ListStreams no declara tipos de recurso, por lo
  # que solo admite Resource = "*" (nivel de acceso List).
  # https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonkinesis.html
  #
  # La politica de ejemplo oficial de Streaming Ingestion la
  # incluye en un statement propio ("ListStream"):
  # https://docs.aws.amazon.com/redshift/latest/dg/materialized-view-streaming-ingestion-getting-started.html
  #
  # Solo lista nombres de streams; no otorga lectura de datos.
  # La lectura (statement anterior) queda limitada al ARN del
  # stream del proyecto, mas estricta que el ejemplo oficial
  # (stream/* de la cuenta).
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
