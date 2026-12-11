
# ============================================================
# OUTPUTS DEL MODULO REDSHIFT SERVERLESS
# PRE-ENTREGA 06 - DATA ENGINEERING
# ============================================================

# ============================================================
# 1. NAMESPACE
# ============================================================

output "namespace_name" {
  description = "Nombre del namespace de Redshift Serverless"
  value       = aws_redshiftserverless_namespace.analytics.namespace_name
}

output "namespace_arn" {
  description = "ARN del namespace de Redshift Serverless"
  value       = aws_redshiftserverless_namespace.analytics.arn
}


# ============================================================
# 2. WORKGROUP
# ============================================================

output "workgroup_name" {
  description = "Nombre del workgroup de Redshift Serverless"
  value       = aws_redshiftserverless_workgroup.analytics.workgroup_name
}

output "workgroup_arn" {
  description = "ARN del workgroup de Redshift Serverless"
  value       = aws_redshiftserverless_workgroup.analytics.arn
}


# ============================================================
# 3. SEGURIDAD
# ============================================================

output "iam_role_arn" {
  description = "ARN del rol IAM de ejecucion de Redshift"
  value       = aws_iam_role.redshift.arn
}

output "security_group_id" {
  description = "ID del Security Group de Redshift"
  value       = aws_security_group.redshift.id
}


# ============================================================
# 4. BASE DE DATOS
# ============================================================

output "database_name" {
  description = "Nombre de la base de datos analitica"
  value       = var.redshift_db_name
}
