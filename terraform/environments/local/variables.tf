# ============================================================
# CONFIGURACION DEL ENTORNO LOCAL
# ============================================================
variable "environment" {
  description = "Nombre logico del entorno local"
  type        = string
  default     = "local"
  nullable    = false
}

variable "aws_region" {
  description = "Region emulada por LocalStack"
  type        = string
  default     = "us-east-1"
  nullable    = false
}

variable "localstack_endpoint" {
  description = "Endpoint HTTP de LocalStack accesible desde el host"
  type        = string
  default     = "http://127.0.0.1:4566"
  nullable    = false

  validation {
    condition     = can(regex("^http://127\\.0\\.0\\.1:[0-9]{1,5}$", var.localstack_endpoint))
    error_message = "El endpoint debe ser HTTP y usar exclusivamente 127.0.0.1 con un puerto explicito."
  }
}

variable "vpc_cidr" {
  description = "CIDR de la VPC del laboratorio"
  type        = string
  default     = "10.0.0.0/16"
}

variable "private_subnet_a_cidr" {
  description = "CIDR de la primera subred privada"
  type        = string
  default     = "10.0.1.0/24"
}

variable "private_subnet_b_cidr" {
  description = "CIDR de la segunda subred privada"
  type        = string
  default     = "10.0.2.0/24"
}

variable "private_subnet_a_az" {
  description = "AZ explicita de la primera subred; null usa el valor del modulo"
  type        = string
  default     = null
}

variable "private_subnet_b_az" {
  description = "AZ explicita de la segunda subred; null usa el valor del modulo"
  type        = string
  default     = null
}

variable "data_bucket_name" {
  description = "Bucket de datos del laboratorio"
  type        = string
  default     = "lakehouse"
  nullable    = false
}

variable "data_prefix" {
  description = "Prefijo de datos crudos de Firehose"
  type        = string
  default     = "bronze"
  nullable    = false
}

variable "warehouse_prefix" {
  description = "Prefijo del warehouse Iceberg local"
  type        = string
  default     = "warehouse"
  nullable    = false
}

variable "stream_name" {
  description = "Nombre del stream Kinesis local"
  type        = string
  default     = "data-engineering-local-stream"
  nullable    = false
}

variable "shard_count" {
  description = "Cantidad de shards provisionados"
  type        = number
  default     = 2
  nullable    = false
}

variable "retention_hours" {
  description = "Retencion del stream en horas"
  type        = number
  default     = 24
  nullable    = false
}
