# ============================================================
# KINESIS DATA STREAM
# ============================================================

# Recibe eventos en tiempo real enviados por productores.
# Utilizamos capacidad provisionada para controlar los shards.

resource "aws_kinesis_stream" "ingestion" {

  # Nombre dinamico basado en el entorno.
  name = coalesce(var.stream_name, "data-engineering-${var.environment}-ingestion")

  # Capacidad de escritura y lectura del stream.
  shard_count = var.shard_count

  # Modo de capacidad exigido por el checkpoint.
  stream_mode_details {
    stream_mode = "PROVISIONED"
  }

  # Cifrado KMS habilitado por defecto; LocalStack puede desactivarlo.
  encryption_type = var.enable_kinesis_kms ? "KMS" : "NONE"
  kms_key_id      = var.enable_kinesis_kms ? var.kinesis_kms_key_id : null

  # Tiempo de retencion parametrizado (horas).
  retention_period = var.retention_hours

  # Etiquetas para identificar y organizar recursos.
  tags = {
    Project     = "data-engineering"
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}
