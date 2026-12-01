
# ============================================================
# ARTEFACTO S3 - APACHE FLINK
# DATA ENGINEERING - CAPSTONE
# ============================================================

# Publica el artefacto de Flink en el bucket S3 de DEV.
#
# La ubicacion local del artefacto se proporciona mediante
# una variable de Terraform.
#
# La publicacion se realiza mediante Terraform.

resource "aws_s3_object" "flink_application" {

  # Reutilizar el bucket del modulo Storage.
  bucket = module.storage.data_bucket_name

  # Mantener la ubicacion del artefacto en S3.
  key = "artifacts/flink/application.zip"

  # Ruta local del artefacto proporcionada externamente.
  source = var.flink_artifact_path

  # Detectar cambios en el paquete.
  source_hash = filemd5(var.flink_artifact_path)

  # Tipo de archivo.
  content_type = "application/zip"

  # Cifrado SSE-S3.
  server_side_encryption = "AES256"

  tags = {
    Name        = "flink-application"
    Environment = var.environment
    Project     = "data-engineering"
    ManagedBy   = "terraform"
  }
}
