# Backend remoto AWS: configuración parcial.
# El bucket y la región se suministran al inicializar mediante
# -backend-config, a partir del bootstrap existente.
# Se conserva la clave y el mecanismo histórico de bloqueo.
terraform {
  backend "s3" {
    key            = "dev/terraform.tfstate"
    encrypt        = true
    dynamodb_table = "data-engineering-terraform-locks"
  }
}
