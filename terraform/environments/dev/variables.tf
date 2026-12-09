# ============================================================
# VARIABLES DEL ENTORNO DEV
# ============================================================

# Nombre del entorno de despliegue.
# Permite identificar los recursos pertenecientes a DEV.
variable "environment" {
  description = "Nombre del entorno de despliegue"
  type        = string
  default     = "dev"
}

# Región de AWS donde se desplegará la infraestructura.
variable "aws_region" {
  description = "Región de AWS donde se desplegará la infraestructura"
  type        = string
  default     = "us-east-1"
}

# Rango de direcciones IP utilizado por la VPC.
# Se define como variable para evitar hardcodear el CIDR
# dentro del módulo de red.
variable "vpc_cidr" {
  description = "CIDR principal de la VPC"
  type        = string
  default     = "10.0.0.0/16"
}


# ============================================================
# CONFIGURACION REDSHIFT SERVERLESS
# PRE-ENTREGA 06 - DATA ENGINEERING
# ============================================================

# Redshift permanece deshabilitado por defecto
# para evitar despliegues y costos accidentales.

variable "enable_redshift" {
  description = "Habilitar Amazon Redshift Serverless"
  type        = bool
  default     = false
}

variable "redshift_base_capacity" {
  description = "Capacidad base de Redshift Serverless en RPU"
  type        = number
  default     = 8
}

variable "redshift_db_name" {
  description = "Nombre de la base de datos analitica"
  type        = string
  default     = "analytics"
}

variable "redshift_admin_username" {
  description = "Usuario administrador de Redshift"
  type        = string
  default     = "redshiftadmin"
}

# ============================================================
# ARTEFACTO DE APACHE FLINK
# ============================================================

variable "flink_artifact_path" {
  description = "Ruta local del JAR Java compilado de Apache Flink (flink-app/target/lakehouse-local.jar)"
  type        = string
  nullable    = false

  validation {
    condition     = endswith(lower(var.flink_artifact_path), ".jar")
    error_message = "flink_artifact_path debe apuntar al JAR Java generado por Maven."
  }
}