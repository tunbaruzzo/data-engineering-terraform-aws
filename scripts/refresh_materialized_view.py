# ============================================================
# DATA ENGINEERING - CAPSTONE REALTIME
# REFRESCO PERIODICO DE LA VISTA MATERIALIZADA
# ============================================================
# Evolucion del script de la Pre-entrega 06 (F06-04):
#
# - Proceso independiente del consumidor, con el usuario mv_refresh_app
#   (hereda mv_refresh_owner, propietario de la vista). Ingesta y refresco
#   usan roles separados.
# - REFRESH MATERIALIZED VIEW CONCURRENTLY: los lectores siguen consultando
#   la version anterior mientras se recalcula (requiere el indice unico
#   idx_mv_transactions_unique; ver sql/migrations/001_capstone_pipeline.sql).
# - Cada refresco exitoso queda en analytics.mv_refresh_log en la MISMA
#   transaccion que el REFRESH: inicio, fin, filas y maximo arrival_timestamp.
#   Un fallo se registra como FAILED en otra transaccion; nunca como OK.
# - Sin refrescos simultaneos: candado consultivo de transaccion; si otro
#   refresco esta en curso, este intento se omite (no espera ni se encola).
#
# Uso:
#   python scripts/refresh_materialized_view.py          (un refresco)
#   python scripts/refresh_materialized_view.py --loop   (servicio periodico)
# En Compose: servicio mv-refresh (perfil pipeline).
#
# Codigos de salida: 0 detencion ordenada o refresco unico OK; 1 refresco unico
# fallido; 75 fallos transitorios consecutivos agotados; 78 error permanente.

import argparse
import hashlib
import json
import os
import signal
import sys
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

REFRESH_USER = "mv_refresh_app"
LOOPBACK_HOSTS = ("127.0.0.1", "localhost")
DOCKER_DB_HOST = "postgres"
DOCKER_DB_PORT = 5432
VIEW = "analytics.mv_transactions"

EXIT_OK = 0
EXIT_FAILED_ONCE = 1
EXIT_TRANSIENT_EXHAUSTED = 75
EXIT_PERMANENT = 78

# SQLSTATE permanentes: autenticacion (28), privilegios u objetos (42), base (3D).
PERMANENT_SQLSTATE_PREFIXES = ("28", "42", "3D")


# ============================================================
# 1. CONFIGURACION
# ============================================================

class ConfigError(ValueError):
    """Configuracion invalida o fuera del laboratorio local."""


@dataclass(frozen=True)
class RefreshConfig:
    db_host: str
    db_port: int
    db_name: str
    db_user: str
    db_password: str = field(repr=False)
    interval: float = 30.0
    max_consecutive_failures: int = 5
    heartbeat_file: str | None = None


def _load_dotenv():
    env_file = PROJECT_ROOT / ".env"
    if env_file.is_file():
        try:
            from dotenv import load_dotenv
        except ImportError:
            return
        load_dotenv(env_file, override=False)


def load_config(env=None):
    env = os.environ if env is None else env

    def required(name, fallback=None):
        value = env.get(name) or (env.get(fallback) if fallback else None)
        if not value:
            raise ConfigError(f"Falta la variable: {name}")
        return value

    def number(name, default, kind, low, high):
        raw = env.get(name)
        if raw in (None, ""):
            return default
        try:
            value = kind(raw)
        except ValueError as exc:
            raise ConfigError(f"{name} no es numerico") from exc
        if not low <= value <= high:
            raise ConfigError(f"{name} fuera de rango [{low}, {high}]")
        return value

    # MV_REFRESH_DB_HOST/PORT son opcionales: por compatibilidad con la PE06 se
    # usan INGESTION_DB_HOST/PORT (misma instancia PostgreSQL) si faltan.
    try:
        port = int(required("MV_REFRESH_DB_PORT", "INGESTION_DB_PORT"))
    except ValueError as exc:
        raise ConfigError("Puerto PostgreSQL no numerico") from exc
    config = RefreshConfig(
        db_host=required("MV_REFRESH_DB_HOST", "INGESTION_DB_HOST"),
        db_port=port,
        db_name=required("POSTGRES_DB"),
        db_user=required("MV_REFRESH_DB_USER"),
        db_password=required("MV_REFRESH_DB_PASSWORD"),
        interval=number("MV_REFRESH_INTERVAL_SECONDS", 30.0, float, 5.0, 3600.0),
        max_consecutive_failures=number("MV_REFRESH_MAX_CONSECUTIVE_FAILURES", 5, int, 1, 100),
        heartbeat_file=env.get("MV_REFRESH_HEARTBEAT_FILE") or None,
    )
    validate_config(config)
    return config


# ============================================================
# 2. SEGURIDAD LOCAL
# ============================================================

def validate_config(config):
    docker_db = config.db_host == DOCKER_DB_HOST and config.db_port == DOCKER_DB_PORT
    host_db = config.db_host in LOOPBACK_HOSTS and 1024 <= config.db_port <= 65535
    if not (docker_db or host_db):
        raise ConfigError("PostgreSQL debe ser loopback o postgres:5432 (red Compose)")
    if config.db_user != REFRESH_USER:
        raise ConfigError(f"Usuario de refresco no autorizado (se espera {REFRESH_USER})")


def connect(config):
    import psycopg

    return psycopg.connect(host=config.db_host, port=config.db_port, dbname=config.db_name,
                           user=config.db_user, password=config.db_password,
                           connect_timeout=5, autocommit=True,
                           application_name="capstone-mv-refresh")


# ============================================================
# 3. REFRESCO REGISTRADO
# ============================================================

# Clave estable del candado consultivo (bigint), compartida por todas las
# instancias del refresco. pg_try_advisory_xact_lock no requiere privilegios y
# se libera al terminar la transaccion (COMMIT o ROLLBACK).
REFRESH_LOCK_KEY = int.from_bytes(
    hashlib.sha256(b"capstone-mv-refresh:analytics.mv_transactions").digest()[:8], "big", signed=True)


def log_event(event_name, **fields):
    entry = {"utc": datetime.now(timezone.utc).isoformat(timespec="milliseconds"), "event": event_name}
    entry.update(fields)
    print(json.dumps(entry, default=str, separators=(",", ":")), flush=True)


def refresh_once(conn, fail_after_refresh=False):
    """Devuelve dict con status OK o SKIPPED; propaga la excepcion si falla.

    REFRESH CONCURRENTLY admite ejecutarse dentro de un bloque de transaccion
    (a diferencia de CREATE INDEX CONCURRENTLY; comprobado en PostgreSQL 16).
    """
    with conn.transaction():
        with conn.cursor() as cursor:
            cursor.execute("SELECT pg_try_advisory_xact_lock(%s)", (REFRESH_LOCK_KEY,))
            if not cursor.fetchone()[0]:
                return {"status": "SKIPPED"}
            cursor.execute("SELECT clock_timestamp()")
            started_at = cursor.fetchone()[0]
            cursor.execute(f"REFRESH MATERIALIZED VIEW CONCURRENTLY {VIEW}")
            if fail_after_refresh:
                raise RuntimeError("FALLO_SIMULADO: despues del REFRESH, antes de registrar")
            # Conteo y frescura de la version recien publicada de la vista.
            cursor.execute(
                f"SELECT count(*), max(arrival_timestamp), clock_timestamp() FROM {VIEW}")
            row_count, max_arrival, finished_at = cursor.fetchone()
            # Misma transaccion: si el INSERT falla, el REFRESH tambien se revierte
            # y no existe un OK sin refresco ni un refresco sin su registro.
            cursor.execute(
                """
                INSERT INTO analytics.mv_refresh_log (
                    started_at, finished_at, status, row_count, max_arrival_timestamp
                )
                VALUES (%s, %s, 'OK', %s, %s)
                """,
                (started_at, finished_at, row_count, max_arrival),
            )
    freshness = (finished_at - max_arrival).total_seconds() if max_arrival else None
    return {"status": "OK", "started_at": started_at, "finished_at": finished_at,
            "duration_ms": int((finished_at - started_at).total_seconds() * 1000),
            "row_count": row_count, "max_arrival_timestamp": max_arrival,
            "freshness_seconds": freshness}


def record_failure(conn, started_at, exc):
    """Registra FAILED en una transaccion propia. Devuelve True si quedo registrado."""
    try:
        with conn.transaction():
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO analytics.mv_refresh_log (
                        started_at, finished_at, status, error_class, sqlstate
                    )
                    VALUES (LEAST(%s, clock_timestamp()), clock_timestamp(), 'FAILED', %s, %s)
                    """,
                    (started_at, type(exc).__name__, getattr(exc, "sqlstate", None)),
                )
        return True
    except Exception as log_exc:  # noqa: BLE001 - se informa por stdout
        log_event("refresh_failure_not_logged", error=type(log_exc).__name__)
        return False


def is_permanent(exc):
    state = getattr(exc, "sqlstate", None) or ""
    return isinstance(exc, ConfigError) or state.startswith(PERMANENT_SQLSTATE_PREFIXES)


# ============================================================
# 4. SERVICIO PERIODICO
# ============================================================

class RefreshService:

    def __init__(self, config, connect_fn, stop=None, sleep=None):
        self.config = config
        self.connect_fn = connect_fn
        self.stop = stop or threading.Event()
        self.sleep = sleep or self.stop.wait
        self.conn = None
        self.failures = 0

    def _drop(self):
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:  # noqa: BLE001
                pass
        self.conn = None

    def attempt(self):
        """Un intento: 'OK', 'SKIPPED' o 'FAILED' (con la excepcion)."""
        started = datetime.now(timezone.utc)
        try:
            if self.conn is None or self.conn.closed:
                self.conn = self.connect_fn()
            result = refresh_once(self.conn)
        except Exception as exc:  # noqa: BLE001 - clasificado por el llamador
            logged = False
            if self.conn is not None and not self.conn.closed:
                logged = record_failure(self.conn, started, exc)
            else:
                self._drop()
            log_event("refresh_failed", error=type(exc).__name__,
                      sqlstate=getattr(exc, "sqlstate", None), logged=logged)
            return "FAILED", exc
        if result["status"] == "SKIPPED":
            log_event("refresh_skipped", reason="otro refresco en curso")
        else:
            log_event("refresh_ok", **{k: v for k, v in result.items() if k != "status"})
        return result["status"], None

    def run(self):
        log_event("refresh_service_started", view=VIEW, interval=self.config.interval)
        try:
            while not self.stop.is_set():
                status, exc = self.attempt()
                if status == "FAILED":
                    if is_permanent(exc):
                        return EXIT_PERMANENT
                    self.failures += 1
                    self._drop()
                    if self.failures >= self.config.max_consecutive_failures:
                        log_event("refresh_failures_exhausted", attempts=self.failures)
                        return EXIT_TRANSIENT_EXHAUSTED
                else:
                    self.failures = 0
                    if self.config.heartbeat_file:
                        Path(self.config.heartbeat_file).write_text(
                            datetime.now(timezone.utc).isoformat(), encoding="utf-8")
                self.sleep(self.config.interval)
            return EXIT_OK
        finally:
            self._drop()
            log_event("refresh_service_stopped")


# ============================================================
# 5. EJECUCION
# ============================================================

def main(argv=None):
    parser = argparse.ArgumentParser(description="Refresco de analytics.mv_transactions")
    parser.add_argument("--loop", action="store_true", help="Ejecutar refrescos periodicos")
    args = parser.parse_args(argv)
    _load_dotenv()
    try:
        config = load_config()
    except ConfigError as exc:
        log_event("config_error", detail=str(exc))
        return EXIT_PERMANENT
    service = RefreshService(config, lambda: connect(config))
    if not args.loop:
        status, exc = service.attempt()
        service._drop()
        if status == "FAILED":
            return EXIT_PERMANENT if is_permanent(exc) else EXIT_FAILED_ONCE
        return EXIT_OK

    def request_stop(signum, _frame):
        log_event("stop_requested", signal=signal.Signals(signum).name)
        service.stop.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    return service.run()


if __name__ == "__main__":
    sys.exit(main())
