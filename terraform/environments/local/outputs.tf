# ============================================================
# OUTPUTS PARA CONFIGURACION Y AUDITORIA DEL LABORATORIO
# ============================================================
output "aws_region" {
  description = "Region del laboratorio"
  value       = var.aws_region
}

output "localstack_endpoint" {
  description = "Endpoint de LocalStack desde el host"
  value       = var.localstack_endpoint
}

output "vpc_id" {
  description = "VPC local"
  value       = module.network.vpc_id
}

output "private_subnet_ids" {
  description = "Subredes privadas del laboratorio"
  value       = module.network.private_subnet_ids
}

output "private_route_table_id" {
  description = "Tabla de rutas privada"
  value       = module.network.private_route_table_id
}

output "s3_vpc_endpoint_id" {
  description = "Gateway Endpoint S3"
  value       = module.network.s3_vpc_endpoint_id
}

output "data_bucket_name" {
  description = "Bucket S3 de datos"
  value       = module.storage.data_bucket_name
}

output "data_bucket_arn" {
  description = "ARN del bucket S3 de datos"
  value       = module.storage.data_bucket_arn
}

output "warehouse_uri" {
  description = "Ubicacion del warehouse Iceberg"
  value       = "s3://${module.storage.data_bucket_name}/${var.warehouse_prefix}/"
}

output "data_prefix" {
  description = "Prefijo de datos crudos"
  value       = module.storage.data_prefix
}

output "stream_name" {
  description = "Nombre del stream Kinesis"
  value       = module.kinesis.stream_name
}

output "stream_arn" {
  description = "ARN del stream Kinesis"
  value       = module.kinesis.stream_arn
}

output "shard_count" {
  description = "Cantidad de shards"
  value       = module.kinesis.shard_count
}

output "retention_hours" {
  description = "Retencion de Kinesis en horas"
  value       = module.kinesis.retention_hours
}

output "firehose_name" {
  description = "Nombre del delivery stream Firehose"
  value       = module.kinesis.firehose_name
}

output "firehose_arn" {
  description = "ARN del delivery stream Firehose"
  value       = module.kinesis.firehose_arn
}

output "data_processing_execution_role_arn" {
  description = "ARN del rol de procesamiento"
  value       = module.identity.data_processing_execution_role_arn
}

output "audit_readonly_role_arn" {
  description = "ARN del rol de auditoria"
  value       = module.identity.audit_readonly_role_arn
}
