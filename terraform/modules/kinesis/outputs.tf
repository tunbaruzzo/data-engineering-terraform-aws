# ============================================================
# OUTPUTS DEL MODULO KINESIS
# ============================================================

# Nombre del stream para productores y pruebas.
output "stream_name" {
  description = "Nombre del Kinesis Data Stream"
  value       = aws_kinesis_stream.ingestion.name
}

# ARN del stream para permisos IAM y Firehose.
output "stream_arn" {
  description = "ARN del Kinesis Data Stream"
  value       = aws_kinesis_stream.ingestion.arn
}

# Nombre y ARN del delivery stream para verificaciones reproducibles.
output "firehose_name" {
  description = "Nombre del Firehose Delivery Stream"
  value       = aws_kinesis_firehose_delivery_stream.ingestion.name
}

output "firehose_arn" {
  description = "ARN del Firehose Delivery Stream"
  value       = aws_kinesis_firehose_delivery_stream.ingestion.arn
}

output "shard_count" {
  description = "Cantidad de shards configurados"
  value       = aws_kinesis_stream.ingestion.shard_count
}

output "retention_hours" {
  description = "Retencion configurada en horas"
  value       = aws_kinesis_stream.ingestion.retention_period
}
