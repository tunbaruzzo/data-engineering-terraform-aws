
# ============================================================
# PRE-ENTREGA 06 - DATA ENGINEERING
# REFRESCO PERIODICO DE VISTA MATERIALIZADA
# ============================================================

import argparse
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg
from dotenv import load_dotenv


# ============================================================
# 1. CONFIGURACION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")


def required_env(name):
    value = os.getenv(name)

    if not value:
        raise ValueError(f"Falta variable: {name}")

    return value


DB_HOST = required_env("INGESTION_DB_HOST")
DB_PORT = int(required_env("INGESTION_DB_PORT"))
DB_NAME = required_env("POSTGRES_DB")

DB_USER = required_env("MV_REFRESH_DB_USER")
DB_PASSWORD = required_env("MV_REFRESH_DB_PASSWORD")

INTERVAL = int(required_env("MV_REFRESH_INTERVAL_SECONDS"))


# ============================================================
# 2. SEGURIDAD LOCAL
# ============================================================

def validate_config():
    if DB_HOST not in ("localhost", "127.0.0.1"):
        raise ValueError("PostgreSQL debe ser local")

    if DB_PORT != 5433:
        raise ValueError("Puerto PostgreSQL inesperado")

    if DB_USER != "mv_refresh_app":
        raise ValueError("Usuario de refresco no autorizado")

    if INTERVAL < 1:
        raise ValueError("Intervalo de refresco invalido")


# ============================================================
# 3. REFRESCAR VISTA
# ============================================================

def refresh_view():
    """Ejecutar el refresco con usuario limitado."""

    with psycopg.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        connect_timeout=5,
        autocommit=True,
    ) as conn:

        with conn.cursor() as cursor:
            cursor.execute(
                "REFRESH MATERIALIZED VIEW CONCURRENTLY "
                "analytics.mv_transactions"
            )

    timestamp = datetime.now(timezone.utc).isoformat(
        timespec="seconds"
    )

    print(f"[{timestamp}] Refresco completado: OK", flush=True)


# ============================================================
# 4. EJECUCION
# ============================================================

def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--loop",
        action="store_true",
        help="Ejecutar refrescos periodicos",
    )

    args = parser.parse_args()

    validate_config()

    if not args.loop:
        refresh_view()
        return

    print(f"Refresco automatico cada {INTERVAL} segundos")

    try:
        while True:
            refresh_view()
            time.sleep(INTERVAL)

    except KeyboardInterrupt:
        print("\nRefresco detenido por el usuario")


if __name__ == "__main__":
    main()
