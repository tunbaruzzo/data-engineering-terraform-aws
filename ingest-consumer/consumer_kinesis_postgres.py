# ============================================================
# DATA ENGINEERING - CAPSTONE REALTIME
# CONSUMIDOR CONTINUO KINESIS -> POSTGRESQL
# ============================================================
# Evolucion del consumidor por lotes de la Pre-entrega 06 (F06-04, F06-05):
#
# - Un unico bucle recorre todos los shards (sin hilos ni frameworks) y
#   reutiliza NextShardIterator entre lecturas.
# - Posicion inicial: AFTER_SEQUENCE_NUMBER si hay checkpoint persistido;
#   TRIM_HORIZON si no lo hay. Un iterador vencido (ExpiredIteratorException)
#   se reconstruye desde el checkpoint persistido, nunca desde memoria.
# - Contrato comun con Flink (common/event_contract.py). Los invalidos se
#   guardan en kinesis_rejected_events con motivo, payload crudo e identidad
#   Kinesis (stream, shard, secuencia).
# - Cada respuesta de GetRecords se confirma en UNA transaccion: validos +
#   rechazados + checkpoint del ultimo registro. Si la transaccion se revierte
#   o su resultado es incierto (fallo durante el COMMIT), la posicion en memoria
#   no avanza: se vuelve a leer el checkpoint persistido.
# - Idempotencia: ON CONFLICT DO NOTHING sobre (stream, shard, secuencia) y
#   (stream, transaction_id). Esta deduplicacion no vence; la de Flink usa un
#   TTL de 24 h en tiempo de procesamiento: no son equivalentes sin limite.
# - Reintentos acotados con backoff exponencial y jitter; errores permanentes
#   detienen el proceso con un codigo explicito (no se descartan registros).
# - Cierre ordenado con Ctrl+C o SIGTERM: termina la transaccion en curso.
#
# Uso (equipo local, endpoints de loopback del laboratorio):
#   python ingest-consumer/consumer_kinesis_postgres.py --check   (sin leer registros)
#   python ingest-consumer/consumer_kinesis_postgres.py           (servicio continuo)
# En Compose: servicio ingest-consumer (perfil pipeline).
#
# Codigos de salida: 0 detencion ordenada; 75 reintentos transitorios agotados;
# 78 error permanente o configuracion invalida.

import argparse
import json
import os
import random
import signal
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from common import event_contract  # noqa: E402

# ============================================================
# 1. CONFIGURACION
# ============================================================

STREAM_DEFAULT = "data-engineering-local-stream"
LOCAL_ACCOUNT = "000000000000"
LOOPBACK_HOSTS = ("127.0.0.1", "localhost")
DOCKER_KINESIS_HOST = "localstack"
DOCKER_KINESIS_PORT = 4566
DOCKER_DB_HOST = "postgres"
DOCKER_DB_PORT = 5432
INGESTION_USER = "ingestion_app"
PROXY_VARS = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy")

EXIT_OK = 0
EXIT_TRANSIENT_EXHAUSTED = 75
EXIT_PERMANENT = 78


def _load_dotenv():
    # En el equipo local se lee .env; en el contenedor no existe (no se copia a
    # la imagen) y las variables llegan desde Compose. Nunca sobrescribe el entorno.
    env_file = PROJECT_ROOT / ".env"
    if env_file.is_file():
        try:
            from dotenv import load_dotenv
        except ImportError:
            return
        load_dotenv(env_file, override=False)


_load_dotenv()

# Compatibilidad con los scripts de verificacion de la Pre-entrega 06.
KINESIS_STREAM = os.getenv("KINESIS_STREAM_NAME") or STREAM_DEFAULT


class ConfigError(ValueError):
    """Configuracion invalida o fuera del laboratorio local."""


@dataclass(frozen=True)
class ConsumerConfig:
    endpoint: str
    stream: str
    region: str
    db_host: str
    db_port: int
    db_name: str
    db_user: str
    db_password: str = field(repr=False)
    # GetRecords admite 5 llamadas/s por shard: con una llamada por shard y
    # vuelta, un intervalo >= 0.2 s respeta el limite.
    poll_interval: float = 1.0
    get_records_limit: int = 1000
    max_retries: int = 8
    backoff_base: float = 0.5
    backoff_max: float = 30.0
    stats_interval: float = 30.0
    shard_refresh_interval: float = 300.0
    heartbeat_file: str | None = None


def _number(env, name, default, kind, low, high):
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


def _required(env, name):
    value = env.get(name)
    if not value:
        raise ConfigError(f"Falta la variable: {name}")
    return value


def load_config(env=None):
    env = os.environ if env is None else env
    config = ConsumerConfig(
        endpoint=_required(env, "KINESIS_ENDPOINT_URL"),
        stream=_required(env, "KINESIS_STREAM_NAME"),
        region=_required(env, "KINESIS_REGION"),
        db_host=_required(env, "INGESTION_DB_HOST"),
        db_port=_number(env, "INGESTION_DB_PORT", None, int, 1, 65535) or 0,
        db_name=_required(env, "POSTGRES_DB"),
        db_user=_required(env, "INGESTION_DB_USER"),
        db_password=_required(env, "INGESTION_DB_PASSWORD"),
        poll_interval=_number(env, "CONSUMER_POLL_INTERVAL_SECONDS", 1.0, float, 0.2, 60.0),
        get_records_limit=_number(env, "CONSUMER_GET_RECORDS_LIMIT", 1000, int, 1, 10000),
        max_retries=_number(env, "CONSUMER_MAX_RETRIES", 8, int, 1, 20),
        backoff_base=_number(env, "CONSUMER_BACKOFF_BASE_SECONDS", 0.5, float, 0.05, 10.0),
        backoff_max=_number(env, "CONSUMER_BACKOFF_MAX_SECONDS", 30.0, float, 0.1, 300.0),
        stats_interval=_number(env, "CONSUMER_STATS_INTERVAL_SECONDS", 30.0, float, 1.0, 3600.0),
        shard_refresh_interval=_number(env, "CONSUMER_SHARD_REFRESH_SECONDS", 300.0, float, 10.0, 86400.0),
        heartbeat_file=env.get("CONSUMER_HEARTBEAT_FILE") or None,
    )
    validate_config(config, env)
    return config


# ============================================================
# 2. PROTECCION CONTRA AWS REAL
# ============================================================

def validate_config(config, env=None):
    """Solo dos topologias: equipo local (loopback) o red Compose del laboratorio."""
    env = os.environ if env is None else env
    endpoint = urlparse(config.endpoint)
    if (endpoint.scheme != "http" or endpoint.username or endpoint.password
            or endpoint.path not in ("", "/") or endpoint.query or endpoint.fragment
            or endpoint.port is None):
        raise ConfigError("KINESIS_ENDPOINT_URL debe ser http://<host>:<puerto> sin credenciales ni ruta")
    docker_kinesis = endpoint.hostname == DOCKER_KINESIS_HOST and endpoint.port == DOCKER_KINESIS_PORT
    host_kinesis = endpoint.hostname in LOOPBACK_HOSTS and 1024 <= endpoint.port <= 65535
    if not (docker_kinesis or host_kinesis):
        raise ConfigError("Kinesis debe ser LocalStack: loopback o localstack:4566 (red Compose)")
    docker_db = config.db_host == DOCKER_DB_HOST and config.db_port == DOCKER_DB_PORT
    host_db = config.db_host in LOOPBACK_HOSTS and 1024 <= config.db_port <= 65535
    if not (docker_db or host_db):
        raise ConfigError("PostgreSQL debe ser loopback o postgres:5432 (red Compose)")
    if docker_kinesis != docker_db:
        raise ConfigError("Kinesis y PostgreSQL deben pertenecer a la misma topologia (host o Compose)")
    if config.db_user != INGESTION_USER:
        raise ConfigError(f"Usuario de ingesta no autorizado (se espera {INGESTION_USER})")
    if config.backoff_max < config.backoff_base:
        raise ConfigError("CONSUMER_BACKOFF_MAX_SECONDS debe ser >= CONSUMER_BACKOFF_BASE_SECONDS")
    if any(env.get(name) for name in PROXY_VARS):
        raise ConfigError("Hay variables de proxy definidas: podrian desviar las conexiones locales")


def _isolate_process_environment():
    # Sin metadata EC2 ni endpoints FIPS/dualstack: el cliente nunca busca AWS real.
    os.environ["AWS_EC2_METADATA_DISABLED"] = "true"
    os.environ["AWS_USE_FIPS_ENDPOINT"] = "false"
    os.environ["AWS_USE_DUALSTACK_ENDPOINT"] = "false"


# ============================================================
# 3. CLIENTES KINESIS Y POSTGRESQL
# ============================================================

def create_kinesis_client(config=None):
    """Cliente Boto3 con credenciales ficticias y endpoint local explicito."""
    import boto3
    from botocore.config import Config

    config = config or load_config()
    _isolate_process_environment()
    # Los reintentos los gestiona el bucle (backoff con jitter y limite propio).
    client_config = Config(connect_timeout=5, read_timeout=15,
                           retries={"total_max_attempts": 1, "mode": "standard"})
    session = boto3.Session(aws_access_key_id="test", aws_secret_access_key="test",
                            region_name=config.region)
    return session.client("kinesis", endpoint_url=config.endpoint, config=client_config)


def verify_local_account(config):
    """STS de LocalStack debe responder la cuenta local ficticia."""
    import boto3
    from botocore.config import Config

    session = boto3.Session(aws_access_key_id="test", aws_secret_access_key="test",
                            region_name=config.region)
    sts = session.client("sts", endpoint_url=config.endpoint,
                         config=Config(connect_timeout=5, read_timeout=15,
                                       retries={"total_max_attempts": 1, "mode": "standard"}))
    if sts.get_caller_identity()["Account"] != LOCAL_ACCOUNT:
        raise ConfigError("Cuenta STS distinta de la cuenta local de LocalStack")


def create_postgres_connection(config=None):
    """Conexion con el usuario de minimo privilegio (ingestion_app)."""
    import psycopg

    config = config or load_config()
    return psycopg.connect(host=config.db_host, port=config.db_port, dbname=config.db_name,
                           user=config.db_user, password=config.db_password,
                           connect_timeout=5, autocommit=True,
                           application_name="capstone-ingest-consumer")


# ============================================================
# 4. SHARDS, CHECKPOINTS E ITERADORES
# ============================================================

def list_stream_shards(kinesis, stream=None):
    paginator = kinesis.get_paginator("list_shards")
    shard_ids = []
    for page in paginator.paginate(StreamName=stream or KINESIS_STREAM):
        shard_ids.extend(s["ShardId"] for s in page.get("Shards", []))
    if not shard_ids:
        raise RuntimeError("No se encontraron shards en el stream")
    return sorted(shard_ids)


def get_last_checkpoint(conn, shard_id, stream=None):
    """Ultima secuencia confirmada del shard, o None si no hay checkpoint."""
    with conn.cursor() as cursor:
        cursor.execute(
            """
            SELECT last_sequence_number
            FROM analytics.kinesis_checkpoints
            WHERE stream_name = %s AND shard_id = %s
            """,
            (stream or KINESIS_STREAM, shard_id),
        )
        row = cursor.fetchone()
    return row[0] if row else None


def create_shard_iterator(kinesis, shard_id, checkpoint, stream=None):
    """AFTER_SEQUENCE_NUMBER con checkpoint; TRIM_HORIZON sin el."""
    params = {"StreamName": stream or KINESIS_STREAM, "ShardId": shard_id}
    if checkpoint is None:
        params["ShardIteratorType"] = "TRIM_HORIZON"
    else:
        params["ShardIteratorType"] = "AFTER_SEQUENCE_NUMBER"
        params["StartingSequenceNumber"] = checkpoint
    iterator = kinesis.get_shard_iterator(**params).get("ShardIterator")
    if not iterator:
        raise RuntimeError(f"No se pudo obtener iterador para {shard_id}")
    return iterator, params["ShardIteratorType"]


# ============================================================
# 5. CONTRATO DE EVENTOS
# ============================================================

def classify_record(record):
    """Mismo contrato que Flink: devuelve event_contract.ContractResult."""
    return event_contract.parse_payload(record["Data"])


def parse_kinesis_record(record):
    """Compatibilidad PE06: evento valido o ValueError con el motivo."""
    result = classify_record(record)
    if not result.valid:
        raise ValueError(f"Evento rechazado ({result.reason}) en secuencia {record['SequenceNumber']}")
    return result.event


def stored_payload(result):
    # El JSONB conserva todos los campos del evento. transaction_id y timestamp se
    # guardan en forma canonica (UUID en minusculas, ISO 8601 UTC con microsegundos
    # truncados como en el contrato) para que los casts de mv_transactions nunca
    # fallen ni redondeen distinto de Flink. El payload original queda en Bronze.
    event = dict(result.event)
    event["transaction_id"] = result.transaction_id
    event["timestamp"] = result.event_time.isoformat()
    return event


# ============================================================
# 6. PERSISTENCIA ATOMICA E IDEMPOTENTE
# ============================================================

@dataclass
class BatchOutcome:
    inserted: int = 0
    duplicates: int = 0
    rejected: int = 0
    rejected_replayed: int = 0
    replayed: int = 0
    checkpoint: str | None = None


class SimulatedFailure(RuntimeError):
    """Fallo inyectado por las pruebas antes del checkpoint."""


def persist_batch(conn, stream, shard_id, records, results, fail_before_checkpoint=False):
    """Una transaccion por respuesta de GetRecords: validos + rechazados + checkpoint.

    Los registros con secuencia <= checkpoint persistido se omiten (relectura).
    Si algo falla, PostgreSQL revierte todo y el checkpoint no avanza.
    """
    from psycopg.types.json import Jsonb

    outcome = BatchOutcome()
    if not records:
        return outcome
    with conn.transaction():
        with conn.cursor() as cursor:
            # Bloquea la fila del checkpoint: serializa escritores del mismo shard.
            cursor.execute(
                """
                SELECT last_sequence_number
                FROM analytics.kinesis_checkpoints
                WHERE stream_name = %s AND shard_id = %s
                FOR UPDATE
                """,
                (stream, shard_id),
            )
            row = cursor.fetchone()
            previous = int(row[0]) if row else None
            for record, result in zip(records, results, strict=True):
                sequence = record["SequenceNumber"]
                if previous is not None and int(sequence) <= previous:
                    outcome.replayed += 1
                    continue
                if result.valid:
                    cursor.execute(
                        """
                        INSERT INTO analytics.kinesis_events (
                            stream_name, shard_id, sequence_number, transaction_id,
                            payload, event_time, approximate_arrival_timestamp
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT DO NOTHING
                        """,
                        (stream, shard_id, sequence, result.transaction_id,
                         Jsonb(stored_payload(result)), result.event_time,
                         record["ApproximateArrivalTimestamp"]),
                    )
                    if cursor.rowcount == 1:
                        outcome.inserted += 1
                    else:
                        outcome.duplicates += 1
                else:
                    cursor.execute(
                        """
                        INSERT INTO analytics.kinesis_rejected_events (
                            stream_name, shard_id, sequence_number, raw_payload, rejection_reason
                        )
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT DO NOTHING
                        """,
                        (stream, shard_id, sequence, bytes(record["Data"]), result.reason),
                    )
                    if cursor.rowcount == 1:
                        outcome.rejected += 1
                    else:
                        outcome.rejected_replayed += 1
            if fail_before_checkpoint:
                raise SimulatedFailure("FALLO_SIMULADO: interrupcion antes del checkpoint")
            last = records[-1]["SequenceNumber"]
            if previous is None or int(last) > previous:
                # Checkpoint monotono: nunca retrocede.
                cursor.execute(
                    """
                    INSERT INTO analytics.kinesis_checkpoints (stream_name, shard_id, last_sequence_number)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (stream_name, shard_id) DO UPDATE SET
                        last_sequence_number = EXCLUDED.last_sequence_number,
                        updated_at = NOW()
                    WHERE analytics.kinesis_checkpoints.last_sequence_number::numeric
                          < EXCLUDED.last_sequence_number::numeric
                    """,
                    (stream, shard_id, last),
                )
                outcome.checkpoint = last
            else:
                outcome.checkpoint = row[0]
    return outcome


def persist_valid_record(conn, shard_id, record, event, simulate_failure=False):
    """Compatibilidad PE06: un evento valido + checkpoint. True si se inserto."""
    result = event_contract.check_event(event)
    if not result.valid:
        raise ValueError(f"Evento no cumple el contrato: {result.reason}")
    try:
        outcome = persist_batch(conn, KINESIS_STREAM, shard_id, [record], [result],
                                fail_before_checkpoint=simulate_failure)
    except SimulatedFailure as exc:
        raise RuntimeError(str(exc)) from exc
    return outcome.inserted == 1


# ============================================================
# 7. CLASIFICACION DE ERRORES
# ============================================================

TRANSIENT_KINESIS_CODES = frozenset({
    "ProvisionedThroughputExceededException", "LimitExceededException", "ThrottlingException",
    "InternalFailure", "InternalFailureException", "ServiceUnavailable",
    "ServiceUnavailableException", "KMSThrottlingException", "RequestTimeout",
    "RequestTimeoutException",
})
PERMANENT_KINESIS_CODES = frozenset({
    "ResourceNotFoundException", "AccessDeniedException", "InvalidArgumentException",
    "UnrecognizedClientException", "KMSAccessDeniedException", "KMSDisabledException",
    "KMSNotFoundException", "ValidationException", "ResourceInUseException",
})
# SQLSTATE de clase 08 (conexion), 40 (serializacion/deadlock), 53 (recursos),
# 57P (cierre del servidor) son transitorios; 28 (autenticacion) y 42 (privilegios,
# objetos inexistentes) son permanentes.
TRANSIENT_SQLSTATE_PREFIXES = ("08", "40", "53", "57P")
PERMANENT_SQLSTATE_PREFIXES = ("28", "42", "22", "23", "3D")


class LockBusy(RuntimeError):
    """Otra instancia del consumidor tiene el candado del stream."""


def instance_lock_key(stream):
    # Clave bigint estable para pg_try_advisory_lock (sin privilegios adicionales).
    import hashlib
    digest = hashlib.sha256(f"capstone-ingest-consumer:{stream}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


def classify_error(exc):
    """'expired', 'transient' o 'permanent'."""
    try:
        from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError, ParamValidationError
    except ImportError:  # pragma: no cover - boto3 es dependencia obligatoria
        BotoCoreError = ClientError = NoCredentialsError = ParamValidationError = ()
    try:
        import psycopg
    except ImportError:  # pragma: no cover
        psycopg = None

    if isinstance(exc, ConfigError):
        return "permanent"
    if isinstance(exc, LockBusy):
        return "transient"
    if ClientError and isinstance(exc, ClientError):
        code = exc.response.get("Error", {}).get("Code", "")
        if code == "ExpiredIteratorException":
            return "expired"
        if code in PERMANENT_KINESIS_CODES:
            return "permanent"
        # Codigos transitorios conocidos y desconocidos: reintento acotado.
        return "transient"
    if NoCredentialsError and isinstance(exc, (NoCredentialsError, ParamValidationError)):
        return "permanent"
    if BotoCoreError and isinstance(exc, BotoCoreError):
        return "transient"
    if psycopg is not None and isinstance(exc, psycopg.Error):
        state = getattr(exc, "sqlstate", None) or ""
        if state.startswith(PERMANENT_SQLSTATE_PREFIXES):
            return "permanent"
        if state.startswith(TRANSIENT_SQLSTATE_PREFIXES) or isinstance(exc, psycopg.OperationalError):
            # Incluye fallos durante el COMMIT: resultado incierto, se resincroniza.
            return "transient"
        return "permanent"
    if isinstance(exc, (ConnectionError, TimeoutError)):
        return "transient"
    return "permanent"


THROTTLING_CODES = frozenset({"ProvisionedThroughputExceededException"})


def is_throttling(exc):
    try:
        from botocore.exceptions import ClientError
    except ImportError:  # pragma: no cover
        return False
    return isinstance(exc, ClientError) and \
        exc.response.get("Error", {}).get("Code") in THROTTLING_CODES


def backoff_delay(attempt, base, cap, rng=random):
    """Backoff exponencial con jitter completo: U(0, min(cap, base * 2^(n-1)))."""
    return rng.uniform(0, min(cap, base * (2 ** (attempt - 1))))


# ============================================================
# 8. OBSERVABILIDAD
# ============================================================

def _utc_now():
    return datetime.now(timezone.utc)


def log_event(event_name, **fields):
    # Solo metadatos: nunca payloads, credenciales ni transaction_id.
    entry = {"utc": _utc_now().isoformat(timespec="milliseconds"), "event": event_name}
    entry.update(fields)
    print(json.dumps(entry, default=str, separators=(",", ":")), flush=True)


@dataclass
class ShardState:
    shard_id: str
    iterator: str | None = None
    iterator_type: str | None = None
    closed: bool = False
    checkpoint: str | None = None
    read: int = 0
    valid_inserted: int = 0
    duplicates: int = 0
    invalid: int = 0
    replayed: int = 0
    retries: int = 0
    errors: int = 0
    expired_iterators: int = 0
    # GetRecords limitado por el cupo compartido del shard (5 llamadas/s entre TODOS
    # los lectores: Flink, Firehose y este consumidor). No es un fallo del consumidor.
    throttled: int = 0
    throttle_streak: int = 0
    next_poll_at: float = 0.0
    resyncs: int = 0
    millis_behind_latest: int | None = None
    # Kinesis -> PostgreSQL: commit menos ApproximateArrivalTimestamp (ultimo lote).
    last_arrival_lag_ms: int | None = None
    # Evento -> PostgreSQL: commit menos event_time del evento mas reciente del lote.
    last_end_to_end_ms: int | None = None
    last_commit_utc: str | None = None

    def snapshot(self):
        return {k: v for k, v in self.__dict__.items() if k not in ("iterator", "next_poll_at")}


# ============================================================
# 9. BUCLE CONTINUO
# ============================================================

class Consumer:

    def __init__(self, config, kinesis, connect, stop=None, sleep=None, clock=time.monotonic,
                 rng=random, now=_utc_now):
        self.config = config
        self.kinesis = kinesis
        self.connect = connect
        self.stop = stop or threading.Event()
        self.sleep = sleep or self.stop.wait
        self.clock = clock
        self.rng = rng
        self.now = now
        self.conn = None
        self.shards = {}
        self.failures = 0
        self.current_shard = None
        self._last_stats = clock()
        self._last_discovery = None

    # --- conexion y shards ---------------------------------------------------

    def _ensure_connection(self):
        if self.conn is None or self.conn.closed:
            self.conn = self.connect()
            # Una sola instancia por stream: candado de sesion (se libera al cerrar
            # la conexion). Con dos instancias no habria duplicados, pero si lecturas
            # y bloqueos redundantes.
            with self.conn.cursor() as cursor:
                cursor.execute("SELECT pg_try_advisory_lock(%s)", (instance_lock_key(self.config.stream),))
                acquired = cursor.fetchone()[0]
            if not acquired:
                raise LockBusy("Otra instancia del consumidor procesa este stream")
            log_event("postgres_connected")

    def _drop_connection(self):
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:  # noqa: BLE001 - cierre best effort
                pass
        self.conn = None

    def _discover_shards(self):
        for shard_id in list_stream_shards(self.kinesis, self.config.stream):
            if shard_id not in self.shards:
                self.shards[shard_id] = ShardState(shard_id)
                log_event("shard_discovered", shard=shard_id)
        self._last_discovery = self.clock()

    def _resync(self, state):
        """Posicion desde el checkpoint persistido (nunca desde memoria)."""
        state.checkpoint = get_last_checkpoint(self.conn, state.shard_id, self.config.stream)
        state.iterator, state.iterator_type = create_shard_iterator(
            self.kinesis, state.shard_id, state.checkpoint, self.config.stream)
        state.resyncs += 1
        log_event("iterator_created", shard=state.shard_id, type=state.iterator_type,
                  checkpoint=state.checkpoint)

    # --- una lectura por shard -------------------------------------------------

    def _poll_shard(self, state):
        if self.clock() < state.next_poll_at:
            return False                       # shard en espera por limitacion de cupo
        if state.iterator is None:
            self._resync(state)
        try:
            response = self.kinesis.get_records(ShardIterator=state.iterator,
                                                Limit=self.config.get_records_limit)
        except Exception as exc:
            if classify_error(exc) == "expired":
                state.expired_iterators += 1
                state.iterator = None
                log_event("iterator_expired", shard=state.shard_id)
                return False
            if is_throttling(exc):
                # Backoff exponencial con jitter SOLO para este shard; el iterador sigue
                # siendo valido y el otro shard continua. No cuenta para el limite de
                # reintentos consecutivos: con lectores compartidos es una condicion
                # esperada (ver Enhanced Fan-Out en la arquitectura AWS).
                state.throttled += 1
                state.throttle_streak += 1
                state.next_poll_at = self.clock() + max(
                    self.config.poll_interval,
                    backoff_delay(state.throttle_streak, self.config.backoff_base,
                                  self.config.backoff_max, self.rng))
                return False
            state.errors += 1
            raise
        state.throttle_streak = 0
        records = response.get("Records", [])
        state.millis_behind_latest = response.get("MillisBehindLatest")
        if records:
            results = [classify_record(r) for r in records]
            try:
                outcome = persist_batch(self.conn, self.config.stream, state.shard_id, records, results)
            except Exception:
                # Rollback o resultado incierto: no avanzar en memoria.
                state.iterator = None
                state.errors += 1
                raise
            commit = self.now()
            state.read += len(records)
            state.valid_inserted += outcome.inserted
            state.duplicates += outcome.duplicates
            state.invalid += outcome.rejected + outcome.rejected_replayed
            state.replayed += outcome.replayed
            state.checkpoint = outcome.checkpoint
            state.last_commit_utc = commit.isoformat(timespec="milliseconds")
            state.last_arrival_lag_ms = int((commit - records[-1]["ApproximateArrivalTimestamp"])
                                            .total_seconds() * 1000)
            times = [r.event_time for r in results if r.valid]
            if times:
                state.last_end_to_end_ms = int((commit - max(times)).total_seconds() * 1000)
            log_event("batch_committed", shard=state.shard_id, read=len(records),
                      inserted=outcome.inserted, duplicates=outcome.duplicates,
                      rejected=outcome.rejected, rejected_replayed=outcome.rejected_replayed,
                      replayed=outcome.replayed, checkpoint=outcome.checkpoint,
                      millis_behind_latest=state.millis_behind_latest,
                      arrival_lag_ms=state.last_arrival_lag_ms,
                      end_to_end_ms=state.last_end_to_end_ms)
        next_iterator = response.get("NextShardIterator")
        if next_iterator is None:
            state.closed = True
            state.iterator = None
            log_event("shard_closed", shard=state.shard_id)
        else:
            state.iterator = next_iterator
        return bool(records) and bool(state.millis_behind_latest)

    def run_once(self):
        """Una vuelta sobre todos los shards. True si conviene volver a leer pronto."""
        self._ensure_connection()
        if self._last_discovery is None or \
                self.clock() - self._last_discovery >= self.config.shard_refresh_interval:
            self._discover_shards()
        busy = False
        for state in self.shards.values():
            if self.stop.is_set():
                break
            if not state.closed:
                self.current_shard = state.shard_id
                busy = self._poll_shard(state) or busy
        self.current_shard = None
        return busy

    # --- servicio ---------------------------------------------------------------

    def _heartbeat(self):
        if self.config.heartbeat_file:
            Path(self.config.heartbeat_file).write_text(self.now().isoformat(), encoding="utf-8")

    def _stats(self, force=False):
        if force or self.clock() - self._last_stats >= self.config.stats_interval:
            for state in self.shards.values():
                log_event("shard_stats", **state.snapshot())
            self._last_stats = self.clock()

    def run(self):
        log_event("consumer_started", stream=self.config.stream,
                  poll_interval=self.config.poll_interval, limit=self.config.get_records_limit,
                  max_retries=self.config.max_retries)
        try:
            while not self.stop.is_set():
                try:
                    busy = self.run_once()
                    self.failures = 0
                except Exception as exc:  # noqa: BLE001 - clasificado abajo
                    kind = classify_error(exc)
                    if kind == "permanent":
                        log_event("permanent_error", error=type(exc).__name__,
                                  sqlstate=getattr(exc, "sqlstate", None))
                        return EXIT_PERMANENT
                    self.failures += 1
                    if self.current_shard in self.shards:
                        self.shards[self.current_shard].retries += 1
                    if _is_db_error(exc) or isinstance(exc, LockBusy):
                        # Conexion nueva en el proximo intento: descarta sesiones rotas.
                        self._drop_connection()
                    if self.failures > self.config.max_retries:
                        log_event("retries_exhausted", error=type(exc).__name__,
                                  attempts=self.failures)
                        return EXIT_TRANSIENT_EXHAUSTED
                    delay = backoff_delay(self.failures, self.config.backoff_base,
                                          self.config.backoff_max, self.rng)
                    log_event("transient_error", error=type(exc).__name__,
                              sqlstate=getattr(exc, "sqlstate", None), attempt=self.failures,
                              backoff_seconds=round(delay, 3))
                    self.sleep(delay)
                    continue
                self._heartbeat()
                self._stats()
                self.sleep(0.2 if busy else self.config.poll_interval)
            return EXIT_OK
        finally:
            self._stats(force=True)
            self._drop_connection()
            log_event("consumer_stopped")


def _is_db_error(exc):
    try:
        import psycopg
    except ImportError:  # pragma: no cover
        return False
    return isinstance(exc, psycopg.Error)


# ============================================================
# 10. LINEA DE COMANDOS
# ============================================================

def check(config):
    """Verifica cuenta local, stream, shards y checkpoints. No lee registros."""
    verify_local_account(config)
    kinesis = create_kinesis_client(config)
    summary = kinesis.describe_stream_summary(StreamName=config.stream)["StreamDescriptionSummary"]
    if summary["StreamStatus"] != "ACTIVE" or f":{config.region}:{LOCAL_ACCOUNT}:" not in summary["StreamARN"]:
        raise ConfigError("Stream inactivo o fuera de la cuenta y region locales")
    shards = list_stream_shards(kinesis, config.stream)
    with create_postgres_connection(config) as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT current_user")
            user = cursor.fetchone()[0]
        checkpoints = {s: get_last_checkpoint(conn, s, config.stream) for s in shards}
    log_event("check_ok", stream=config.stream, status=summary["StreamStatus"], shards=shards,
              db_user=user, checkpoints=checkpoints)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Consumidor continuo Kinesis -> PostgreSQL")
    parser.add_argument("--check", action="store_true", help="Verificar conexiones sin leer registros")
    args = parser.parse_args(argv)
    try:
        config = load_config()
        if args.check:
            check(config)
            return EXIT_OK
        verify_local_account(config)
        consumer = Consumer(config, create_kinesis_client(config),
                            lambda: create_postgres_connection(config))

        def request_stop(signum, _frame):
            log_event("stop_requested", signal=signal.Signals(signum).name)
            consumer.stop.set()

        signal.signal(signal.SIGINT, request_stop)
        signal.signal(signal.SIGTERM, request_stop)
        return consumer.run()
    except Exception as exc:  # noqa: BLE001 - salida explicita
        kind = classify_error(exc)
        log_event("startup_error", error=type(exc).__name__, error_kind=kind,
                  detail=str(exc) if isinstance(exc, ConfigError) else None)
        return EXIT_PERMANENT if kind == "permanent" else EXIT_TRANSIENT_EXHAUSTED


if __name__ == "__main__":
    sys.exit(main())
