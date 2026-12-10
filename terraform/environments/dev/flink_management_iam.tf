
# ============================================================
# IAM - ADMINISTRACION DE APACHE FLINK
# PRE-ENTREGA 04 - DATA ENGINEERING
# ============================================================

# Permisos para administrar exclusivamente nuestra
# aplicacion Flink desde Terraform y AWS CLI.

locals {
  flink_app_arn = "arn:aws:kinesisanalytics:${var.aws_region}:${data.aws_caller_identity.current.account_id}:application/data-engineering-${var.environment}-flink"

  flink_execution_role_arn = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${var.environment}-flink-execution-role"
}

resource "aws_iam_group_policy" "flink_management" {

  name  = "DataEngineeringFlinkManagementAccess"
  group = "data-engineering-lab"

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid    = "CreateFlinkApplication"
        Effect = "Allow"

        # CreateApplication no declara tipos de recurso en la
        # Service Authorization Reference (Managed Service for
        # Apache Flink V2): solo admite Resource = "*". Se acota
        # con las condiciones de etiquetas que la accion admite
        # (aws:RequestTag/${TagKey} y aws:TagKeys):
        # https://docs.aws.amazon.com/service-authorization/latest/reference/list_kinesisanalyticsv2.html
        #
        # Las etiquetas exigidas coinciden con las que declara
        # aws_kinesisanalyticsv2_application en modules/flink/main.tf
        # (Name, Environment, Project y ManagedBy; sin default_tags
        # en el provider).
        Action = [
          "kinesisanalytics:CreateApplication"
        ]

        Resource = "*"

        Condition = {
          StringEquals = {
            "aws:RequestTag/Project"     = "data-engineering"
            "aws:RequestTag/Environment" = var.environment
          }
          "ForAllValues:StringEquals" = {
            "aws:TagKeys" = ["Name", "Environment", "Project", "ManagedBy"]
          }
        }
      },

      {
        Sid    = "ManageProjectFlinkApplication"
        Effect = "Allow"

        Action = [
          "kinesisanalytics:DescribeApplication",
          "kinesisanalytics:UpdateApplication",
          "kinesisanalytics:StartApplication",
          "kinesisanalytics:StopApplication",
          "kinesisanalytics:DeleteApplication",
          "kinesisanalytics:CreateApplicationPresignedUrl",
          "kinesisanalytics:TagResource",
          "kinesisanalytics:UntagResource",
          "kinesisanalytics:ListTagsForResource"
        ]

        Resource = local.flink_app_arn
      },

      {
        Sid    = "ListFlinkApplications"
        Effect = "Allow"

        Action = [
          "kinesisanalytics:ListApplications"
        ]

        Resource = "*"
      },

      {
        Sid    = "PassFlinkExecutionRole"
        Effect = "Allow"

        Action = [
          "iam:PassRole"
        ]

        Resource = local.flink_execution_role_arn

        Condition = {
          StringEquals = {
            "iam:PassedToService" = "kinesisanalytics.amazonaws.com"
          }
        }
      }
    ]
  })
}


# ============================================================
# CONSULTA DE COSTOS AWS - SOLO LECTURA
# ============================================================

resource "aws_iam_group_policy" "billing_readonly" {

  name  = "DataEngineeringBillingReadOnly"
  group = "data-engineering-lab"

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid    = "ReadCostExplorer"
        Effect = "Allow"

        # A diferencia de los listados, GetCostAndUsage (nivel Read)
        # admite opcionalmente el tipo de recurso billingview y la
        # condicion aws:ResourceTag/${TagKey}:
        # https://docs.aws.amazon.com/service-authorization/latest/reference/list_awscostexplorerservice.html
        # Se mantiene "*" porque la documentacion no publica un ARN
        # literal de la vista de facturacion PRIMARY (se obtiene con
        # ListBillingViews en la cuenta real). Otorga lectura de datos
        # de costos a usuarios humanos del grupo, no acceso a recursos
        # del pipeline. Mejora pendiente en AWS real: acotar al ARN de
        # la vista PRIMARY obtenido de la cuenta.
        Action = [
          "ce:GetCostAndUsage"
        ]

        Resource = "*"
      }
    ]
  })
}


# ============================================================
# AWS GLUE - ADMINISTRACION DEL LAKEHOUSE DESDE TERRAFORM
# ============================================================

resource "aws_iam_group_policy" "glue_deployer" {

  name  = "DataEngineeringGlueDeployer"
  group = "data-engineering-lab"

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid    = "ManageLakehouseDatabase"
        Effect = "Allow"

        Action = [
          "glue:CreateDatabase",
          "glue:GetDatabase",
          "glue:GetDatabases",
          "glue:DeleteDatabase",
          "glue:GetTags",
          "glue:TagResource",
          "glue:UntagResource"
        ]

        Resource = [
          "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog",
          "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:database/lakehouse_db"
        ]
      },
      {
        Sid    = "ManageLakehouseTables"
        Effect = "Allow"

        Action = [
          "glue:CreateTable",
          "glue:GetTable",
          "glue:GetTables",
          "glue:SearchTables",
          "glue:UpdateTable",
          "glue:DeleteTable"
        ]

        Resource = [
          "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog",
          "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:database/lakehouse_db",
          "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/lakehouse_db/*"
        ]
      }
    ]
  })
}