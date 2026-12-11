# ============================================================
# COMPOSICION DEL ENTORNO LOCAL - CAPSTONE REALTIME
# ============================================================
# Reutiliza los mismos modulos que el entorno AWS.
# Flink, PostgreSQL y el catalogo JDBC se ejecutan en Docker.
# Managed Flink, Glue y Redshift se definen en environments/dev.

# La cuenta se consulta exclusivamente mediante el provider local.
data "aws_caller_identity" "current" {}

module "network" {
  source = "../../modules/network"

  environment           = var.environment
  aws_region            = var.aws_region
  vpc_cidr              = var.vpc_cidr
  private_subnet_a_cidr = var.private_subnet_a_cidr
  private_subnet_b_cidr = var.private_subnet_b_cidr
  private_subnet_a_az   = var.private_subnet_a_az
  private_subnet_b_az   = var.private_subnet_b_az
}

module "storage" {
  source = "../../modules/storage"

  environment    = var.environment
  aws_account_id = data.aws_caller_identity.current.account_id
  bucket_name    = var.data_bucket_name
  data_prefix    = var.data_prefix
}

module "identity" {
  source = "../../modules/identity"

  environment                    = var.environment
  data_bucket_arn                = module.storage.data_bucket_arn
  data_prefix                    = var.warehouse_prefix
  audit_additional_data_prefixes = [module.storage.data_prefix]
}

module "kinesis" {
  source = "../../modules/kinesis"

  environment               = var.environment
  stream_name               = var.stream_name
  shard_count               = var.shard_count
  retention_hours           = var.retention_hours
  enable_kinesis_kms        = false
  data_bucket_arn           = module.storage.data_bucket_arn
  data_prefix               = module.storage.data_prefix
  firehose_hive_date_prefix = false
}
