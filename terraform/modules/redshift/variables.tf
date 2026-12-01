
# ============================================================
# VARIABLES DEL MODULO REDSHIFT SERVERLESS
# PRE-ENTREGA 06 - DATA ENGINEERING
# ============================================================

# ============================================================
# 1. CONFIGURACION GENERAL
# ============================================================

variable "environment" {
  description = "Nombre del entorno de despliegue"
  type        = string
}

variable "aws_region" {
  description = "Region AWS del entorno"
  type        = string
}

variable "aws_account_id" {
  description = "ID de la cuenta AWS obtenido dinamicamente"
  type        = string

  validation {
    condition     = can(regex("^[0-9]{12}$", var.aws_account_id))
    error_message = "El ID de cuenta AWS debe tener 12 digitos."
  }
}


# ============================================================
# 2. CONFIGURACION DE RED
# ============================================================

variable "vpc_id" {
  description = "ID de la VPC existente"
  type        = string
}

variable "vpc_cidr" {
  description = "CIDR autorizado para conexiones a Redshift"
  type        = string

  validation {
    condition     = can(cidrhost(var.vpc_cidr, 0))
    error_message = "El CIDR de la VPC debe ser valido."
  }
}

variable "private_subnet_ids" {
  description = "IDs de las subredes privadas existentes"
  type        = list(string)

  validation {
    condition     = length(distinct(var.private_subnet_ids)) >= 2
    error_message = "Se requieren al menos dos subredes distintas."
  }
}


# ============================================================
# 3. INTEGRACION CON KINESIS
# ============================================================

variable "kinesis_stream_arn" {
  description = "ARN del Kinesis Data Stream autorizado"
  type        = string
}

# La clave administrada por AWS alias/aws/kinesis no requiere
# permisos IAM personalizados de KMS.
#
# Esta variable permite contemplar una futura migracion
# hacia una clave administrada por el cliente.

variable "kinesis_kms_key_arn" {
  description = "ARN opcional de una clave KMS personalizada"
  type        = string
  default     = null
}


# ============================================================
# 4. INTEGRACION CON GLUE DATA CATALOG
# ============================================================

variable "glue_database_name" {
  description = "Nombre de la base Lakehouse en Glue"
  type        = string
}

variable "glue_database_arn" {
  description = "ARN de la base Lakehouse en Glue"
  type        = string
}


# ============================================================
# 5. CONFIGURACION REDSHIFT SERVERLESS
# ============================================================

variable "redshift_base_capacity" {
  description = "Capacidad base en RPU para el laboratorio"
  type        = number
  default     = 8

  validation {
    condition = contains(
      [8, 16, 24, 32],
      var.redshift_base_capacity
    )

    error_message = "La capacidad del laboratorio debe ser 8, 16, 24 o 32 RPU."
  }
}

variable "redshift_db_name" {
  description = "Nombre de la base de datos Redshift"
  type        = string
  default     = "analytics"

  validation {
    condition = can(
      regex("^[a-z][a-z0-9_]{0,62}$", var.redshift_db_name)
    )

    error_message = "El nombre de la base de datos no es valido."
  }
}

variable "redshift_admin_username" {
  description = "Usuario administrador del namespace"
  type        = string
  default     = "redshiftadmin"

  validation {
    condition = can(
      regex("^[a-z][a-z0-9_]{0,62}$", var.redshift_admin_username)
    )

    error_message = "El nombre del administrador no es valido."
  }
}
