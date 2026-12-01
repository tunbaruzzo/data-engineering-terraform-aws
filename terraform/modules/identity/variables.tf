# ============================================================
# VARIABLES DEL MÓDULO DE IDENTIDAD
# ============================================================

# Nombre lógico del entorno.
# Ejemplos: dev, staging, prod.
variable "environment" {
  description = "Nombre del entorno que utiliza el módulo de identidad"
  type        = string
}

# ARN del bucket S3 de datos.
#
# Este valor llega desde el módulo storage y permite
# construir políticas IAM sin hardcodear el nombre del bucket.
variable "data_bucket_arn" {
  description = "ARN del bucket S3 principal de datos"
  type        = string
}

# Prefijo dentro del bucket al que podrá acceder
# el rol de procesamiento.
#
# En nuestro entorno DEV utilizamos: bronze
variable "data_prefix" {
  description = "Prefijo S3 autorizado para procesamiento"
  type        = string

  validation {
    condition     = trim(var.data_prefix, "/") != "" && var.data_prefix == trim(var.data_prefix, "/") && !strcontains(var.data_prefix, "*") && !strcontains(var.data_prefix, "?")
    error_message = "El prefijo debe ser no vacio, sin barras exteriores ni comodines IAM."
  }
}

# ============================================================
# CONFIGURACION DEL ROL DE AUDITORIA
# ============================================================

variable "audit_additional_data_prefixes" {
  description = "Prefijos S3 adicionales de solo lectura para auditoria"
  type        = list(string)
  default     = []

  validation {
    condition = alltrue([
      for prefix in var.audit_additional_data_prefixes :
      trim(prefix, "/") != "" && prefix == trim(prefix, "/") && !strcontains(prefix, "*") && !strcontains(prefix, "?")
    ])
    error_message = "Los prefijos deben ser no vacios, sin barras exteriores ni comodines IAM."
  }
}

variable "audit_trusted_principal_arns" {
  description = "ARN de identidades IAM autorizadas a asumir el rol de auditoria; lista vacia conserva la delegacion a la cuenta actual"
  type        = list(string)
  default     = []

  validation {
    condition = alltrue([
      for arn in var.audit_trusted_principal_arns :
      can(regex("^arn:aws:iam::[0-9]{12}:(role|user)/[^*?]+$", arn))
    ])
    error_message = "Indicar ARN concretos de roles o usuarios IAM, sin comodines."
  }
}
