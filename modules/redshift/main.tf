
# ============================================================
# AMAZON REDSHIFT SERVERLESS
# PRE-ENTREGA 06 - DATA ENGINEERING
# ============================================================

# Infraestructura preparada para una futura migracion a AWS.
#
# Durante la Pre-entrega 06 se realiza exclusivamente
# la validacion de Terraform, sin desplegar recursos.


# ============================================================
# 1. SECURITY GROUP
# ============================================================

resource "aws_security_group" "redshift" {

  name        = "data-engineering-${var.environment}-redshift-sg"
  description = "Acceso privado a Amazon Redshift Serverless"

  vpc_id = var.vpc_id

  tags = {
    Name        = "data-engineering-${var.environment}-redshift-sg"
    Project     = "data-engineering"
    Environment = var.environment
    ManagedBy   = "terraform"
  }

}


# ============================================================
# 2. REGLA DE ENTRADA
# ============================================================

# Permitir conexiones SQL exclusivamente desde la VPC.
# No se autoriza acceso publico desde Internet.

resource "aws_vpc_security_group_ingress_rule" "redshift_sql" {

  security_group_id = aws_security_group.redshift.id

  description = "Conexiones SQL desde la VPC"

  cidr_ipv4   = var.vpc_cidr
  ip_protocol = "tcp"

  from_port = 5439
  to_port   = 5439

}


# ============================================================
# 3. REGLA DE SALIDA
# ============================================================

# Permitir conexiones HTTPS hacia servicios AWS.
#
# Esta regla no crea rutas, NAT Gateway ni VPC Endpoints.
# La conectividad efectiva se debe verificar antes
# de realizar una migracion real.

resource "aws_vpc_security_group_egress_rule" "redshift_https" {

  security_group_id = aws_security_group.redshift.id

  description = "Comunicaciones HTTPS hacia servicios AWS"

  cidr_ipv4   = "0.0.0.0/0"
  ip_protocol = "tcp"

  from_port = 443
  to_port   = 443

}


# ============================================================
# 4. REDSHIFT SERVERLESS NAMESPACE
# ============================================================

# El namespace administra:
#
# - Base de datos.
# - Usuarios.
# - Almacenamiento.
# - Roles IAM.
# - Credenciales administrativas.

resource "aws_redshiftserverless_namespace" "analytics" {

  namespace_name = "data-engineering-${var.environment}-namespace"

  db_name        = var.redshift_db_name
  admin_username = var.redshift_admin_username

  # Delegar la gestion de la contrasena a Secrets Manager.
  # No almacenar contrasenas administrativas en el codigo.

  manage_admin_password = true

  # Asociar el rol IAM definido dentro de este modulo.

  iam_roles = [
    aws_iam_role.redshift.arn
  ]

  default_iam_role_arn = aws_iam_role.redshift.arn

  # Asegurar que la politica este asociada al rol
  # antes de crear el namespace.

  depends_on = [
    aws_iam_role_policy.redshift_access
  ]

  tags = {
    Project     = "data-engineering"
    Environment = var.environment
    ManagedBy   = "terraform"
  }

}


# ============================================================
# 5. REDSHIFT SERVERLESS WORKGROUP
# ============================================================

# El workgroup administra la capacidad de procesamiento
# y la configuracion de red de Redshift Serverless.

resource "aws_redshiftserverless_workgroup" "analytics" {

  workgroup_name = "data-engineering-${var.environment}-workgroup"

  namespace_name = aws_redshiftserverless_namespace.analytics.namespace_name

  # Capacidad inicial parametrizada en RPU.
  base_capacity = var.redshift_base_capacity

  # Puerto utilizado para conexiones SQL.
  port = 5439

  # Reutilizar las subredes privadas del modulo network.
  subnet_ids = var.private_subnet_ids

  security_group_ids = [
    aws_security_group.redshift.id
  ]

  # Impedir el acceso publico al workgroup.
  publicly_accessible = false

  # AWS admite dos zonas de disponibilidad cuando
  # Enhanced VPC Routing se encuentra deshabilitado.
  #
  # Revisar esta configuracion antes de una migracion
  # productiva que requiera enrutamiento privado reforzado.

  enhanced_vpc_routing = false

  tags = {
    Project     = "data-engineering"
    Environment = var.environment
    ManagedBy   = "terraform"
  }

}
