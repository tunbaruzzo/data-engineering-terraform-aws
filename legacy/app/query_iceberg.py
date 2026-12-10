# ============================================================
# CONSULTA APACHE ICEBERG CON DUCKDB
# PRE-ENTREGA 05 - DATA ENGINEERING
# ============================================================
#
# HISTORICO (trasladado a legacy/ en el Capstone): endpoint S3
# fijo del perfil 4566 de la Pre-entrega 05. Reemplazado por
# app/reconcile_batch.py (--s3-endpoint y --pg-port por
# laboratorio). Se conserva para la trazabilidad de la
# Pre-entrega 05; ejecutar desde la raiz: python legacy/app/...

import sys
from pathlib import Path
import duckdb


# Obtener la ubicacion vigente desde el catalogo JDBC.

metadata_location = sys.argv[1]

if not metadata_location.startswith(
    "s3://lakehouse/warehouse/"
):
    raise ValueError("Ubicacion Iceberg local no valida")


# ============================================================
# CONFIGURACION DUCKDB
# ============================================================

con = duckdb.connect(":memory:")

con.execute("INSTALL httpfs")
con.execute("LOAD httpfs")

con.execute("INSTALL iceberg")
con.execute("LOAD iceberg")


# ============================================================
# CONEXION EXCLUSIVA A LOCALSTACK
# ============================================================

con.execute("""
    CREATE SECRET localstack_secret (
        TYPE S3,
        KEY_ID 'test',
        SECRET 'test',
        REGION 'us-east-1',
        ENDPOINT 'localhost:4566',
        URL_STYLE 'path',
        USE_SSL false,
        SCOPE 's3://lakehouse/'
    )
""")


# ============================================================
# CONSULTA DE LA TABLA ICEBERG
# ============================================================

print("Tabla: lakehouse_db.transaction_metrics")
print("Metadata:", metadata_location)

print("\nResultados de la consulta:\n")

con.sql(
    (Path(__file__).resolve().parents[2]
     / "sql" / "validation" / "iceberg_metrics.sql")
    .read_text(encoding="utf-8"),
    params=[metadata_location]
).show()

con.close()