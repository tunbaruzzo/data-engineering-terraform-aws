# ============================================================
# PRE-ENTREGA 06 / CAPSTONE - DATA ENGINEERING
# PRUEBA DE REPROCESAMIENTO IDEMPOTENTE
# ============================================================
#
# Relee, en cada shard, el registro del checkpoint confirmado y lo
# reprocesa con la funcion real del consumidor (persist_batch). Criterio:
# 0 filas nuevas en kinesis_events y kinesis_rejected_events y checkpoint
# sin cambios en TODOS los shards (una prueba parcial no es exitosa).
#
# Endurecimiento Capstone 1.4.C:
# - Localiza el registro con AT_SEQUENCE_NUMBER (sin depender de los
#   primeros 100 registros del shard).
# - Trata explicitamente un checkpoint que corresponde a un registro
#   rechazado (debe existir en kinesis_rejected_events).
# - Exige el consumidor detenido: toma el mismo candado de instancia
#   (pg_try_advisory_lock) que el consumidor continuo; si esta ocupado,
#   aborta antes de leer o escribir. Mientras dura la prueba, el
#   consumidor no puede arrancar.
# - Respalda las filas de checkpoint en un archivo JSON nuevo antes de
#   reprocesar (--backup-dir, fuera del repositorio).
# - Conserva los controles de aislamiento del consumidor: endpoints de
#   loopback o red Compose y credenciales desde el entorno (load_config).
#
# Correccion 1.7 (conexion de auditoria de solo lectura):
# - ingestion_app solo tiene INSERT sobre kinesis_events y
#   kinesis_rejected_events (minimo privilegio, F06-06): no puede contarlas.
# - Los conteos y la verificacion de rechazados usan una SEGUNDA conexion,
#   separada y explicita, con POSTGRES_ADMIN_USER / POSTGRES_ADMIN_PASSWORD
#   tomados del entorno (.env local; nunca argumentos ni logs). Sus
#   transacciones son READ ONLY (default_transaction_read_only + read_only
#   del driver) y se verifica SHOW transaction_read_only antes de cada
#   consulta; cada lectura termina con rollback.
# - Ambas conexiones deben apuntar a la misma base y al mismo servidor.
# - La conexion de auditoria NUNCA se usa para persist_batch, checkpoints,
#   el candado ni el respaldo: eso sigue con ingestion_app.
# - Herramienta operativa exclusivamente local. En produccion seria
#   preferible un rol auditor dedicado con SELECT acotado.
#
# Uso (PowerShell, con el consumidor detenido):
#   .venv\Scripts\python.exe -B scripts\verify_idempotent_replay.py `
#     --backup-dir <carpeta de evidencias fuera del repositorio>
#
# Salida: 0 = idempotencia validada en todos los shards; 1 = fallo.

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path


# ============================================================
# RESOLUCION DE MODULOS DEL PROYECTO
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(PROJECT_ROOT / "ingest-consumer"))

import consumer_kinesis_postgres as consumer  # noqa: E402


class ReplayError(RuntimeError):
    """La prueba no puede validarse; no se acepta como exitosa."""


# ============================================================
# CONEXION DE AUDITORIA (SOLO LECTURA, EXCLUSIVAMENTE LOCAL)
# ============================================================

AUDIT_USER_VAR = "POSTGRES_ADMIN_USER"
AUDIT_PASSWORD_VAR = "POSTGRES_ADMIN_PASSWORD"
AUDIT_APPLICATION_NAME = "capstone-replay-audit-readonly"


def create_audit_connection(config, env=None, connect=None):
    """Conexion separada para leer conteos; mismo host, puerto y base que la de ingesta."""
    env = os.environ if env is None else env
    user, password = env.get(AUDIT_USER_VAR), env.get(AUDIT_PASSWORD_VAR)
    if not user or not password:
        raise ReplayError(f"Faltan {AUDIT_USER_VAR} / {AUDIT_PASSWORD_VAR} en el entorno (.env local)")
    if user == config.db_user:
        raise ReplayError("La conexion de auditoria debe usar un rol distinto del consumidor")
    if connect is None:
        import psycopg
        connect = psycopg.connect
    conn = connect(host=config.db_host, port=config.db_port, dbname=config.db_name,
                   user=user, password=password, connect_timeout=5, autocommit=False,
                   application_name=AUDIT_APPLICATION_NAME,
                   options="-c default_transaction_read_only=on")
    conn.read_only = True
    return conn


def audit_fetchone(audit, sql, params=None):
    """Una lectura en transaccion READ ONLY verificada; siempre termina con rollback."""
    try:
        with audit.cursor() as cursor:
            cursor.execute("SHOW transaction_read_only")
            if cursor.fetchone()[0] != "on":
                raise ReplayError("La conexion de auditoria no esta en una transaccion de solo lectura")
            cursor.execute(sql, params)
            return cursor.fetchone()
    finally:
        audit.rollback()


IDENTITY_SQL = "SELECT current_database(), inet_server_port(), pg_postmaster_start_time(), current_user"


def verify_same_database(conn, audit, ingestion_user):
    """Ambas conexiones: misma base y mismo servidor; roles distintos."""
    with conn.cursor() as cursor:
        cursor.execute(IDENTITY_SQL)
        ingest_id = cursor.fetchone()
    audit_id = audit_fetchone(audit, IDENTITY_SQL)
    if tuple(ingest_id[:3]) != tuple(audit_id[:3]):
        raise ReplayError("La conexion de auditoria no apunta a la misma base que la de ingesta")
    if ingest_id[3] != ingestion_user or audit_id[3] == ingestion_user:
        raise ReplayError("Roles inesperados en las conexiones de ingesta y auditoria")
    return ingest_id[0]


# ============================================================
# EXCLUSION MUTUA CON EL CONSUMIDOR CONTINUO
# ============================================================

def acquire_consumer_lock(conn, stream):
    """Mismo candado de instancia que el consumidor; ocupado => consumidor activo."""
    with conn.cursor() as cursor:
        cursor.execute("SELECT pg_try_advisory_lock(%s)", (consumer.instance_lock_key(stream),))
        acquired = cursor.fetchone()[0]
    if not acquired:
        raise ReplayError(
            "El consumidor continuo (u otra prueba) tiene el candado del stream: "
            "detenerlo antes de verificar el replay"
        )


def release_consumer_lock(conn, stream):
    with conn.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_unlock(%s)", (consumer.instance_lock_key(stream),))


# ============================================================
# LECTURAS DE CONTROL
# ============================================================

def count_rows(audit, stream, shard_id):
    """(eventos validos, rechazados) persistidos para el shard (conexion de auditoria)."""
    events = audit_fetchone(
        audit,
        "SELECT count(*) FROM analytics.kinesis_events WHERE stream_name = %s AND shard_id = %s",
        (stream, shard_id),
    )[0]
    rejected = audit_fetchone(
        audit,
        "SELECT count(*) FROM analytics.kinesis_rejected_events "
        "WHERE stream_name = %s AND shard_id = %s",
        (stream, shard_id),
    )[0]
    return events, rejected


def rejected_exists(audit, stream, shard_id, sequence):
    return audit_fetchone(
        audit,
        "SELECT count(*) FROM analytics.kinesis_rejected_events "
        "WHERE stream_name = %s AND shard_id = %s AND sequence_number = %s",
        (stream, shard_id, sequence),
    )[0] == 1


def backup_checkpoints(conn, stream, directory, now=None):
    """Copia las filas de checkpoint del stream en un archivo JSON nuevo."""
    with conn.cursor() as cursor:
        cursor.execute(
            "SELECT shard_id, last_sequence_number, updated_at FROM analytics.kinesis_checkpoints "
            "WHERE stream_name = %s ORDER BY shard_id",
            (stream,),
        )
        rows = cursor.fetchall()
    stamp = (now or datetime.now(timezone.utc)).strftime("%Y%m%dT%H%M%SZ")
    path = Path(directory) / f"replay-checkpoints-backup-{stamp}.json"
    payload = {
        "stream_name": stream,
        "taken_utc": stamp,
        "checkpoints": [
            {"shard_id": shard, "last_sequence_number": seq,
             "updated_at": updated.isoformat() if hasattr(updated, "isoformat") else str(updated)}
            for shard, seq, updated in rows
        ],
    }
    with open(path, "x", encoding="utf-8") as handle:  # nunca sobrescribe
        json.dump(payload, handle, ensure_ascii=False, indent=2)
    return path


# ============================================================
# LOCALIZACION DEL REGISTRO CONFIRMADO
# ============================================================

def fetch_record_at(kinesis, stream, shard_id, sequence, attempts=5, sleep=time.sleep):
    """Registro exacto del checkpoint mediante AT_SEQUENCE_NUMBER."""
    iterator = kinesis.get_shard_iterator(
        StreamName=stream,
        ShardId=shard_id,
        ShardIteratorType="AT_SEQUENCE_NUMBER",
        StartingSequenceNumber=sequence,
    ).get("ShardIterator")
    for attempt in range(attempts):
        if not iterator:
            break
        try:
            response = kinesis.get_records(ShardIterator=iterator, Limit=1)
        except Exception as exc:  # noqa: BLE001 - se reclasifica con el criterio del consumidor
            if consumer.classify_error(exc) != "transient" or attempt == attempts - 1:
                raise
            sleep(1.0)
            continue
        records = response.get("Records", [])
        if records:
            record = records[0]
            if record["SequenceNumber"] != sequence:
                raise ReplayError(
                    f"{shard_id}: el primer registro no es el del checkpoint "
                    "(posible vencimiento por retencion)"
                )
            return record
        iterator = response.get("NextShardIterator")
        sleep(1.0)
    raise ReplayError(f"{shard_id}: no se pudo leer el registro del checkpoint")


# ============================================================
# REPROCESO DE UN SHARD
# ============================================================

def replay_shard(conn, audit, kinesis, stream, shard_id, sleep=time.sleep):
    """conn: ingestion_app (checkpoint y persist_batch). audit: solo lecturas de control."""
    checkpoint_before = consumer.get_last_checkpoint(conn, shard_id, stream)
    if checkpoint_before is None:
        raise ReplayError(f"{shard_id}: sin checkpoint; la prueba exige ambos shards")

    record = fetch_record_at(kinesis, stream, shard_id, checkpoint_before, sleep=sleep)
    result = consumer.classify_record(record)
    kind = "valido" if result.valid else f"rechazado ({result.reason})"
    if not result.valid and not rejected_exists(audit, stream, shard_id, checkpoint_before):
        raise ReplayError(
            f"{shard_id}: el checkpoint es un registro rechazado que no figura en "
            "kinesis_rejected_events"
        )

    before = count_rows(audit, stream, shard_id)
    # Funcion real del consumidor: misma transaccion, mismas reglas.
    outcome = consumer.persist_batch(conn, stream, shard_id, [record], [result])
    after = count_rows(audit, stream, shard_id)
    checkpoint_after = consumer.get_last_checkpoint(conn, shard_id, stream)

    report = {
        "shard_id": shard_id, "sequence_number": checkpoint_before, "kind": kind,
        "events_before": before[0], "events_after": after[0],
        "rejected_before": before[1], "rejected_after": after[1],
        "inserted": outcome.inserted, "rejected_new": outcome.rejected,
        "replayed": outcome.replayed + outcome.duplicates + outcome.rejected_replayed,
        "checkpoint_unchanged": checkpoint_before == checkpoint_after,
    }
    if (outcome.inserted or outcome.rejected or before != after
            or checkpoint_before != checkpoint_after):
        raise ReplayError(f"Fallo de idempotencia en {shard_id}: {report}")
    return report


def run(conn, audit, kinesis, stream, shards, backup_dir, sleep=time.sleep):
    if len(shards) != 2:
        raise ReplayError("Se esperaban dos shards para esta prueba")
    acquire_consumer_lock(conn, stream)
    try:
        backup = backup_checkpoints(conn, stream, backup_dir)
        print("Respaldo de checkpoints:", backup)
        reports = [replay_shard(conn, audit, kinesis, stream, shard_id, sleep=sleep)
                   for shard_id in shards]
    finally:
        release_consumer_lock(conn, stream)
    return reports


def main(argv=None):
    parser = argparse.ArgumentParser(description="Verifica el replay idempotente del consumidor")
    parser.add_argument("--backup-dir", required=True,
                        help="Carpeta existente, fuera del repositorio, para el respaldo de checkpoints")
    args = parser.parse_args(argv)
    backup_dir = Path(args.backup_dir).resolve()
    if not backup_dir.is_dir():
        print("ERROR: --backup-dir debe ser una carpeta existente", file=sys.stderr)
        return 1
    if backup_dir == PROJECT_ROOT or PROJECT_ROOT in backup_dir.parents:
        print("ERROR: el respaldo no puede quedar dentro del repositorio", file=sys.stderr)
        return 1

    print("=== PRUEBA DE IDEMPOTENCIA ===")
    config = consumer.load_config()  # aislamiento: loopback o red Compose
    kinesis = consumer.create_kinesis_client(config)
    shards = consumer.list_stream_shards(kinesis, config.stream)
    try:
        audit = create_audit_connection(config)
    except ReplayError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    with consumer.create_postgres_connection(config) as conn, audit:
        try:
            database = verify_same_database(conn, audit, config.db_user)
            print(f"Conexiones: ingesta ({config.db_user}) y auditoria de solo lectura "
                  f"sobre la misma base '{database}'")
            reports = run(conn, audit, kinesis, config.stream, shards, backup_dir)
        except ReplayError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
    for report in reports:
        print(json.dumps(report, ensure_ascii=False))
    print(f"\nShards validados: {len(reports)}/{len(shards)}")
    print("PRUEBA COMPLETADA CORRECTAMENTE")
    return 0


if __name__ == "__main__":
    sys.exit(main())
