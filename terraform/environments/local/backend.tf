# Backend remoto exclusivo del laboratorio LocalStack.
# Inicializar con -backend-config=backend.local.hcl.
# El bucket y la region se suministran externamente para evitar
# inicializar este backend sin seleccionar la configuracion local.
# Las credenciales ficticias se proporcionan por entorno de ejecucion.
terraform {
  backend "s3" {
    key = "local/terraform.tfstate"

    encrypt      = true
    use_lockfile = true

    use_path_style              = true
    skip_credentials_validation = true
    skip_metadata_api_check     = true
    skip_requesting_account_id  = true
    skip_region_validation      = true
    skip_s3_checksum            = true
  }
}
