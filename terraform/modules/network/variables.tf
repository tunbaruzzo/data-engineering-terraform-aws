# ============================================================
# VARIABLES DEL MÓDULO NETWORK
# ============================================================

# Entorno al que pertenecen los recursos de red.
variable "environment" {
  description = "Nombre del entorno que utiliza el módulo de red"
  type        = string
}

# Región AWS utilizada para determinar las Availability Zones.
variable "aws_region" {
  description = "Región de AWS utilizada por el módulo de red"
  type        = string
}

# CIDR principal que utilizará la VPC.
# El valor se recibe desde el entorno que consume este módulo.
variable "vpc_cidr" {
  description = "CIDR principal de la VPC"
  type        = string
}

# ============================================================
# CONFIGURACION DE SUBREDES PRIVADAS
# ============================================================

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
  description = "Zona de disponibilidad de la primera subred privada"
  type        = string
  default     = null
}

variable "private_subnet_b_az" {
  description = "Zona de disponibilidad de la segunda subred privada"
  type        = string
  default     = null
}
