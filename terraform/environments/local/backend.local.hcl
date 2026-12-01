# Configuracion versionada sin credenciales del backend local.
# Mantener region, puerto y bucket coherentes con el bootstrap y tflocal.
bucket = "data-engineering-tfstate-local"
region = "us-east-1"

endpoints = {
  s3  = "http://127.0.0.1:4566"
  sts = "http://127.0.0.1:4566"
  iam = "http://127.0.0.1:4566"
}
