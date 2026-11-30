
# ============================================================
# PRE-ENTREGA 06 - DATA ENGINEERING
# CONSULTA INTEGRADA POSTGRESQL + ICEBERG MEDIANTE DUCKDB
# ============================================================

import os
import sys

from pathlib import Path
from datetime import datetime, timedelta, timezone

import duckdb
from dotenv import load_dotenv
from psycopg.conninfo import make_conninfo


# ============================================================
# 1. CONFIGURACION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

load_dotenv(PROJECT_ROOT / ".env")


def required_env(name):
    value = os.getenv(name)

    if not value:
        raise ValueError(f"Falta la variable: {name}")

    return value


DB_HOST = required_env("DUCKDB_DB_HOST")
DB_PORT = int(required_env("DUCKDB_DB_PORT"))
DB_NAME = required_env("DUCKDB_DB_NAME")
DB_USER = required_env("DUCKDB_DB_USER")
DB_PASSWORD = required_env("DUCKDB_DB_PASSWORD")


# ============================================================
# 2. PROTECCION DEL ENTORNO LOCAL
# ============================================================

if DB_HOST not in ("localhost", "127.0.0.1"):
    raise ValueError("PostgreSQL debe ser local")

if DB_PORT != 5433:
    raise ValueError("Puerto PostgreSQL inesperado")

if DB_USER != "duckdb_app":
    raise ValueError("Usuario DuckDB no autorizado")

if DB_NAME != "lakehouse":
    raise ValueError("Base de datos inesperada")


# ============================================================
# 3. VENTANA TEMPORAL PARAMETRIZADA
# ============================================================

# Recibir el inicio de la ventana como argumento.
# Normalizar a UTC para comparar con Iceberg.

if len(sys.argv) != 2:
    raise ValueError(
        "Indicar inicio de ventana en formato ISO 8601 UTC"
    )

window_start = datetime.fromisoformat(
    sys.argv[1].replace("Z", "+00:00")
)

if window_start.tzinfo is None:
    raise ValueError("La ventana debe indicar zona horaria")

window_start = window_start.astimezone(
    timezone.utc
).replace(tzinfo=None)

if window_start.second or window_start.microsecond:
    raise ValueError("La ventana debe comenzar en un minuto exacto")

window_end = window_start + timedelta(seconds=60)


# ============================================================
# 4. SESION DUCKDB Y EXTENSIONES
# ============================================================

con = duckdb.connect(":memory:")

for extension in ("postgres", "httpfs", "iceberg"):
    con.execute(f"INSTALL {extension}")
    con.execute(f"LOAD {extension}")

con.execute("SET TimeZone = 'UTC'")

print("Extensiones postgres, httpfs e iceberg: OK")


# ============================================================
# 5. CONEXION POSTGRESQL DE SOLO LECTURA
# ============================================================

connection_string = make_conninfo(
    host=DB_HOST,
    port=DB_PORT,
    dbname=DB_NAME,
    user=DB_USER,
    password=DB_PASSWORD,
    connect_timeout=5
)

# Escapar comillas para construir el ATTACH.
connection_literal = connection_string.replace("'", "''")

try:
    con.execute(
        f"ATTACH '{connection_literal}' AS pg "
        "(TYPE postgres, READ_ONLY)"
    )

except Exception:
    # Evitar mostrar la cadena de conexion con secretos.
    raise RuntimeError(
        "No se pudo conectar DuckDB con PostgreSQL"
    ) from None

print("PostgreSQL conectado en modo READ_ONLY")
print("Usuario:", DB_USER)


# ============================================================
# 6. CONEXION S3 EXCLUSIVAMENTE LOCALSTACK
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
# 7. OBTENER METADATA VIGENTE DESDE EL CATALOGO JDBC
# ============================================================

metadata_rows = con.execute("""
    SELECT metadata_location
    FROM postgres_query(
        'pg',
        'SELECT metadata_location
         FROM public.iceberg_tables
         WHERE catalog_name = ''jdbc_catalog''
           AND table_namespace = ''lakehouse_db''
           AND table_name = ''transaction_metrics'''
    )
""").fetchall()

if len(metadata_rows) != 1:
    raise RuntimeError(
        "No se encontro una metadata Iceberg unica"
    )

metadata_location = metadata_rows[0][0]

if not metadata_location or not metadata_location.startswith(
    "s3://lakehouse/warehouse/lakehouse_db/transaction_metrics/"
):
    raise ValueError("Ubicacion Iceberg local no valida")

print("Metadata Iceberg recuperada desde catalogo JDBC:")
print(metadata_location)


# ============================================================
# 8. JOIN ENTRE RAMA CALIENTE E HISTORICA
# ============================================================

query = """
WITH params AS (

    SELECT
        CAST(? AS TIMESTAMP) AS start_time,
        CAST(? AS TIMESTAMP) AS end_time

),

hot_events AS (

    SELECT *
    FROM postgres_query(
        'pg',
        'SELECT
            event_type,
            amount,
            event_time AT TIME ZONE ''UTC'' AS event_time_utc
         FROM analytics.mv_transactions'
    )

),

hot_metrics AS (

    SELECT
        DATE_TRUNC('minute', event_time_utc) AS window_start,

        DATE_TRUNC('minute', event_time_utc)
            + INTERVAL '60 seconds' AS window_end,

        event_type,
        COUNT(*) AS transaction_count,
        SUM(amount) AS total_amount,
        AVG(amount) AS average_amount

    FROM hot_events
    CROSS JOIN params

    WHERE event_time_utc >= start_time
      AND event_time_utc < end_time

    GROUP BY 1, 2, 3

),

historical_metrics AS (

    SELECT
        window_start,
        window_end,
        event_type,
        transaction_count,
        total_amount,
        average_amount

    FROM iceberg_scan(?)
    CROSS JOIN params

    WHERE window_start = start_time
      AND window_end = end_time

)

SELECT
    COALESCE(h.event_type, c.event_type) AS event_type,

    h.transaction_count AS historical_count,
    c.transaction_count AS hot_count,

    h.total_amount AS historical_total,
    c.total_amount AS hot_total,

    h.average_amount AS historical_avg,
    c.average_amount AS hot_avg,

    CASE
        WHEN h.event_type IS NULL
            THEN 'MISSING_HISTORICAL'

        WHEN c.event_type IS NULL
            THEN 'MISSING_HOT'

        WHEN h.transaction_count = c.transaction_count

         AND ABS(h.total_amount - c.total_amount) < 0.000001

         AND ABS(h.average_amount - c.average_amount) < 0.000001

            THEN 'OK'

        ELSE 'MISMATCH'

    END AS consistency_status

FROM historical_metrics h

FULL OUTER JOIN hot_metrics c

    ON h.window_start = c.window_start
   AND h.window_end = c.window_end
   AND h.event_type = c.event_type

ORDER BY event_type
"""


# ============================================================
# 9. EJECUCION Y RESULTADOS
# ============================================================

print("\nVentana UTC:", window_start, "-", window_end)
print("\n=== JOIN POSTGRESQL + ICEBERG ===")

result = con.execute(
    query,
    [window_start, window_end, metadata_location]
)

columns = [column[0] for column in result.description]
rows = result.fetchall()

print(" | ".join(columns))

for row in rows:
    print(" | ".join(str(value) for value in row))

print("\nFilas comparadas:", len(rows))

consistent = (
    bool(rows)
    and len({row[0] for row in rows}) == len(rows)
    and all(row[-1] == "OK" for row in rows)
)

con.close()

if not consistent:
    raise RuntimeError(
        "Se detectaron inconsistencias entre las ramas"
    )

print("Consistencia entre ramas: OK")
