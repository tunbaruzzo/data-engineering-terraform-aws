
#!/bin/sh

# ============================================================
# PRE-ENTREGA 06 - DATA ENGINEERING
# CONFIGURACION SEGURA DE USUARIOS POSTGRESQL
# ============================================================

(
    set -eu

    # Verificar que las credenciales esten disponibles.
    : "${CATALOG_DB_PASSWORD:?Password catalogo requerido}"
    : "${INGESTION_DB_PASSWORD:?Password ingesta requerido}"
    : "${MV_REFRESH_DB_PASSWORD:?Password refresh requerido}"
    : "${DUCKDB_DB_PASSWORD:?Password DuckDB requerido}"

    # Recuperar las contrasenas desde variables de entorno.
    # No almacenar secretos en el codigo ni pasarlos
    # como argumentos de linea de comandos.

    psql -X \
        --username "$POSTGRES_USER" \
        --dbname "$POSTGRES_DB" \
        -v ON_ERROR_STOP=1 <<'SQL'

\getenv catalog_password CATALOG_DB_PASSWORD
\getenv ingestion_password INGESTION_DB_PASSWORD
\getenv refresh_password MV_REFRESH_DB_PASSWORD
\getenv duckdb_password DUCKDB_DB_PASSWORD

BEGIN;

ALTER ROLE lakehouse_user
    LOGIN PASSWORD :'catalog_password';

ALTER ROLE ingestion_app
    LOGIN PASSWORD :'ingestion_password';

ALTER ROLE mv_refresh_app
    LOGIN PASSWORD :'refresh_password';

ALTER ROLE duckdb_app
    LOGIN PASSWORD :'duckdb_password';

COMMIT;

SQL

    echo "USUARIOS DE SERVICIO CONFIGURADOS CORRECTAMENTE"
)
