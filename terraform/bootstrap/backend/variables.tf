# Región del backend AWS. Conserva el valor histórico por defecto.
variable "aws_region" {
  description = "Region AWS del bucket de estado y de la tabla de bloqueo"
  type        = string
  default     = "us-east-1"
  nullable    = false
}
