# ============================================================
# VARIABLES DEL MODULO KINESIS
# ============================================================

# Entorno donde se desplegara el stream.
# Ejemplo: dev, qa, prod.
variable "environment" {
  description = "Entorno de despliegue"
  type        = string
}

# Cantidad de shards del Kinesis Data Stream.
# Cada shard soporta hasta 1 MiB/s de escritura.
variable "shard_count" {
  description = "Cantidad de shards del stream"
  type        = number
  default     = 2

  validation {
    condition     = var.shard_count >= 2 && floor(var.shard_count) == var.shard_count
    error_message = "El stream debe tener una cantidad entera de al menos 2 shards."
  }
}

# ARN del bucket S3 existente.
# Lo recibiremos desde el modulo storage.
variable "data_bucket_arn" {
  description = "ARN del bucket S3 del Data Lake"
  type        = string
}

# Prefijo donde Firehose almacenara los datos.
# En nuestro proyecto utilizamos bronze.
variable "data_prefix" {
  description = "Prefijo S3 para los datos crudos"
  type        = string
  default     = "bronze"
}

# Nombre opcional para conservar la nomenclatura de cada entorno.
variable "stream_name" {
  description = "Nombre del stream; null utiliza el nombre historico por entorno"
  type        = string
  default     = null
}

variable "retention_hours" {
  description = "Retencion del stream en horas"
  type        = number
  default     = 24

  validation {
    condition     = var.retention_hours >= 24 && var.retention_hours <= 8760 && floor(var.retention_hours) == var.retention_hours
    error_message = "La retencion debe ser un numero entero entre 24 y 8760 horas."
  }
}

variable "enable_kinesis_kms" {
  description = "Habilitar cifrado KMS del stream; desactivar solo en el laboratorio local"
  type        = bool
  default     = true
  nullable    = false
}

variable "kinesis_kms_key_id" {
  description = "Identificador de la clave KMS del stream"
  type        = string
  default     = "alias/aws/kinesis"
  nullable    = false
}

# Organizacion temporal del prefijo de ingesta de Firehose.
# AWS utiliza formato Hive; LocalStack utiliza su ruta nativa.

variable "firehose_hive_date_prefix" {
  description = "Habilitar prefijos temporales estilo Hive en Firehose"
  type        = bool
  default     = true
  nullable    = false
}
