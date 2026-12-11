
# ============================================================
# AMAZON MANAGED SERVICE FOR APACHE FLINK
# PRE-ENTREGA 04 - DATA ENGINEERING
# ============================================================

# Aplicacion administrada para procesamiento stateful
# de transacciones recibidas desde Kinesis Data Streams.
#
# Capstone 1.4.C: ejecuta la misma aplicacion Java del
# laboratorio (flink-app, clase com.dataengineering.LakehouseJob)
# en modo AWS: catalogo AWS Glue, Amazon S3 y credenciales del
# rol de ejecucion. El artefacto PyFlink de las preentregas 04
# y 05 se conserva solo como historico (README_PREENTREGAS.md).

resource "aws_kinesisanalyticsv2_application" "flink" {

  # ==========================================================
  # IDENTIFICACION DE LA APLICACION
  # ==========================================================

  name = local.flink_application_name

  description = "Procesamiento en tiempo real de transacciones simuladas"

  # Apache Flink 1.20 (Java 11), igual que el laboratorio
  # local (flink.version 1.20.5 en flink-app/pom.xml).
  runtime_environment = "FLINK-1_20"

  # Solo procesamiento streaming.
  application_mode = "STREAMING"

  # Rol IAM especifico de la aplicacion.
  service_execution_role = aws_iam_role.flink_execution.arn

  # Evita arrancar la aplicacion automaticamente.
  # La iniciaremos cuando estemos listos para probar.
  start_application = false

  # ==========================================================
  # CONFIGURACION DE LA APLICACION
  # ==========================================================

  application_configuration {

    # --------------------------------------------------------
    # CODIGO DE LA APLICACION EN S3
    # --------------------------------------------------------

    application_code_configuration {

      # Para aplicaciones Java el JAR (uber JAR de Maven) se
      # publica en S3 y se declara con el tipo ZIPFILE.
      code_content_type = "ZIPFILE"

      code_content {
        s3_content_location {

          bucket_arn     = var.data_bucket_arn
          file_key       = var.flink_artifact_key
          object_version = var.flink_artifact_version
        }
      }
    }

    # --------------------------------------------------------
    # PROPIEDADES DE EJECUCION
    # --------------------------------------------------------

    environment_properties {

      # Grupos leidos por RuntimeConfig.forAws mediante
      # KinesisAnalyticsRuntime.getApplicationProperties().
      # No se declaran endpoints, credenciales ni JDBC: el job
      # los rechaza en modo AWS.

      # Configuracion de nuestro stream de entrada.
      property_group {

        property_group_id = "InputStream0"

        property_map = {
          "stream.arn" = var.kinesis_stream_arn
          "aws.region" = var.aws_region
        }
      }


      # --------------------------------------------------------
      # CONFIGURACION DEL LAKEHOUSE - PRE-ENTREGA 05
      # --------------------------------------------------------

      property_group {

        property_group_id = "LakehouseConfig"

        property_map = {
          # Activacion explicita del modo AWS.
          "runtime.mode" = "aws"

          # Catalogo Glue; la base y transaction_metrics las
          # declara modules/lakehouse. late_events e
          # invalid_events las crea el job en
          # s3://<bucket>/lakehouse/<tabla>/.
          "catalog.type"          = "glue"
          "catalog.name"          = "glue_catalog"
          "catalog.database"      = "lakehouse_db"
          "catalog.metrics_table" = "transaction_metrics"
          "catalog.warehouse"     = "s3://${var.data_bucket_name}/lakehouse/"
          "aws.region"            = var.aws_region

          # Escritura Iceberg con paralelismo 1, como en local.
          "sink.parallelism" = "1"
        }
      }

      # --------------------------------------------------------
      # PARAMETROS TEMPORALES Y DE CUARENTENA
      # --------------------------------------------------------

      # Mismas claves y valores que las variables FLINK_* del
      # laboratorio. El intervalo de checkpoints no se declara
      # aqui: lo fija checkpoint_configuration.
      property_group {

        property_group_id = "JobSettings"

        property_map = {
          "FLINK_WINDOW_SECONDS"           = "60"
          "FLINK_WATERMARK_SECONDS"        = "10"
          "FLINK_IDLENESS_SECONDS"         = "30"
          "FLINK_ALLOWED_LATENESS_SECONDS" = "0"
          "FLINK_DEDUP_TTL_HOURS"          = "24"
          "FLINK_LATE_TABLE"               = "late_events"
          "FLINK_INVALID_TABLE"            = "invalid_events"
        }
      }

    }

    # ========================================================
    # SNAPSHOTS DE LA APLICACION
    # ========================================================

    # Equivalente administrado de los checkpoints retenidos
    # del laboratorio: permite detener, actualizar y reanudar
    # la aplicacion conservando el estado (deduplicacion y
    # ventanas). Los UID de los operadores son los mismos.
    application_snapshot_configuration {

      snapshots_enabled = true
    }

    # ========================================================
    # CONFIGURACION DE APACHE FLINK
    # ========================================================

    flink_application_configuration {

      # ------------------------------------------------------
      # CHECKPOINTING
      # ------------------------------------------------------

      checkpoint_configuration {

        configuration_type = "CUSTOM"

        checkpointing_enabled = true

        # Un checkpoint cada 60 segundos (mismo valor que
        # FLINK_CHECKPOINT_INTERVAL_SECONDS en local). En modo
        # AWS el job no configura checkpoints por codigo.
        checkpoint_interval = 60000

        # Pausa minima de 5 segundos entre checkpoints.
        min_pause_between_checkpoints = 5000
      }

      # ------------------------------------------------------
      # MONITOREO
      # ------------------------------------------------------

      monitoring_configuration {

        configuration_type = "CUSTOM"

        log_level = "INFO"

        metrics_level = "TASK"
      }

      # ------------------------------------------------------
      # PARALELISMO
      # ------------------------------------------------------

      parallelism_configuration {

        configuration_type = "CUSTOM"

        # Una tarea paralela inicial. En modo AWS el job no fija
        # el paralelismo por codigo.
        parallelism = 1

        # Una tarea paralela por KPU.
        parallelism_per_kpu = 1

        # Escalado deshabilitado durante las pruebas.
        auto_scaling_enabled = false
      }
    }
  }

  # ==========================================================
  # CLOUDWATCH LOGGING
  # ==========================================================

  cloudwatch_logging_options {

    log_stream_arn = aws_cloudwatch_log_stream.flink.arn
  }

  # ==========================================================
  # ETIQUETAS
  # ==========================================================

  tags = {
    Name        = local.flink_application_name
    Environment = var.environment
    Project     = "data-engineering"
    ManagedBy   = "terraform"
  }

  # Asegura que los permisos esten definidos antes
  # de crear la aplicacion.
  depends_on = [
    aws_iam_role_policy.flink_permissions
  ]
}
