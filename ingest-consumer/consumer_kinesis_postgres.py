
# ============================================================
# PRE-ENTREGA 06 - DATA ENGINEERING
# CONSUMIDOR KINESIS -> POSTGRESQL
# ============================================================

import os
from pathlib import Path
from urllib.parse import urlparse

import boto3
import psycopg
from dotenv import load_dotenv

import json

# Resolver la ubicacion del productor desde la raiz del proyecto.
import sys
from pathlib import Path

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "producer")
)

from producer_flink import validate_event

from datetime import datetime
from uuid import UUID
from psycopg.types.json import Jsonb

# ============================================================
# 1. CONFIGURACION
# ============================================================

# Cargar .env desde la raiz del repositorio.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")


def required_env(name):
    """Obtener una variable obligatoria sin mostrar secretos."""
    value = os.getenv(name)

    if not value:
        raise ValueError(f"Falta la variable: {name}")

    return value


KINESIS_ENDPOINT = required_env("KINESIS_ENDPOINT_URL")
KINESIS_STREAM = required_env("KINESIS_STREAM_NAME")
KINESIS_REGION = required_env("KINESIS_REGION")

DB_HOST = required_env("INGESTION_DB_HOST")
DB_PORT = int(required_env("INGESTION_DB_PORT"))
DB_USER = required_env("INGESTION_DB_USER")
DB_PASSWORD = required_env("INGESTION_DB_PASSWORD")
DB_NAME = required_env("POSTGRES_DB")


# ============================================================
# 2. PROTECCION CONTRA AWS REAL
# ============================================================

def validate_local_environment():
    """Impedir conexiones fuera del laboratorio local."""

    endpoint = urlparse(KINESIS_ENDPOINT)

    if (
        endpoint.scheme != "http"
        or endpoint.hostname not in ("localhost", "127.0.0.1")
        or endpoint.port != 4566
        or endpoint.username is not None
        or endpoint.password is not None
        or endpoint.path not in ("", "/")
        or endpoint.query
        or endpoint.fragment
    ):
        raise ValueError(
            "Kinesis debe apuntar a LocalStack local:4566"
        )

    if DB_HOST not in ("localhost", "127.0.0.1"):
        raise ValueError(
            "PostgreSQL debe estar en localhost"
        )

    if DB_PORT != 5433:
        raise ValueError(
            "Puerto PostgreSQL local inesperado"
        )


# ============================================================
# 3. CLIENTE KINESIS
# ============================================================

def create_kinesis_client():
    """Crear cliente Boto3 con credenciales ficticias."""

    validate_local_environment()

    return boto3.client(
        "kinesis",
        endpoint_url=KINESIS_ENDPOINT,
        region_name=KINESIS_REGION,
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )


# ============================================================
# 4. DESCUBRIMIENTO DE SHARDS
# ============================================================

def list_stream_shards(kinesis):
    """Obtener todos los shards del stream local."""

    paginator = kinesis.get_paginator("list_shards")
    shard_ids = []

    for page in paginator.paginate(
        StreamName=KINESIS_STREAM
    ):
        for shard in page.get("Shards", []):
            shard_ids.append(shard["ShardId"])

    if not shard_ids:
        raise RuntimeError(
            "No se encontraron shards en el stream"
        )

    return sorted(shard_ids)

# ============================================================
# 5. CONEXION POSTGRESQL
# ============================================================

def create_postgres_connection():
    """Conectar utilizando el usuario de minimo privilegio."""

    validate_local_environment()

    return psycopg.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        connect_timeout=5,
        autocommit=True,
    )

# ============================================================
# 6. RECUPERACION DE CHECKPOINTS
# ============================================================

def get_last_checkpoint(conn, shard_id):
    """
    Obtener la ultima secuencia confirmada de un shard.

    Si no existe checkpoint, devolver None.
    """

    query = """
        SELECT last_sequence_number
        FROM analytics.kinesis_checkpoints
        WHERE stream_name = %s
          AND shard_id = %s
    """

    with conn.cursor() as cursor:
        cursor.execute(
            query,
            (KINESIS_STREAM, shard_id)
        )

        result = cursor.fetchone()

    return result[0] if result else None


# ============================================================
# 7. POSICION INICIAL DE LECTURA
# ============================================================

def create_shard_iterator(kinesis, shard_id, checkpoint):
    """
    Crear un iterador de lectura para un shard.

    Sin checkpoint: comenzar desde TRIM_HORIZON.
    Con checkpoint: continuar despues de la ultima
    secuencia confirmada.
    """

    if checkpoint is None:
        iterator_type = "TRIM_HORIZON"
    else:
        iterator_type = "AFTER_SEQUENCE_NUMBER"

    params = {
        "StreamName": KINESIS_STREAM,
        "ShardId": shard_id,
        "ShardIteratorType": iterator_type,
    }

    if checkpoint is not None:
        params["StartingSequenceNumber"] = checkpoint

    response = kinesis.get_shard_iterator(**params)

    iterator = response.get("ShardIterator")

    if not iterator:
        raise RuntimeError(
            f"No se pudo obtener iterador para {shard_id}"
        )

    return iterator, iterator_type


# ============================================================
# 8. VALIDACION DE EVENTOS KINESIS
# ============================================================

def parse_kinesis_record(record):
    """
    Convertir un registro Kinesis a JSON y validar
    que cumpla el contrato de eventos existente.
    """

    sequence_number = record["SequenceNumber"]

    # Interpretar los bytes recibidos desde Kinesis.
    try:
        payload = record["Data"].decode("utf-8")
        event = json.loads(payload)

    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(
            f"JSON invalido en secuencia {sequence_number}"
        ) from exc

    # Validar la estructura y los datos del evento.
    if not isinstance(event, dict) or not validate_event(event):
        raise ValueError(
            f"Evento no cumple el contrato: {sequence_number}"
        )

    return event


# ============================================================
# 9. PERSISTENCIA IDEMPOTENTE
# ============================================================

def persist_valid_record(
    conn, shard_id, record, event, simulate_failure=False
):
    """
    Guardar evento y checkpoint en una transaccion.

    Retorna True si inserta un evento nuevo.
    Retorna False si la secuencia ya fue procesada
    o el registro ya estaba almacenado.
    """

    sequence_number = record["SequenceNumber"]

    event_time = datetime.fromisoformat(
        event["timestamp"].replace("Z", "+00:00")
    )

    if event_time.tzinfo is None:
        raise ValueError("Timestamp sin zona horaria")

    transaction_id = UUID(event["transaction_id"])

    # Momento aproximado de llegada del evento a Kinesis.
    approximate_arrival_timestamp = record["ApproximateArrivalTimestamp"]

    # Ambas operaciones se confirman o revierten juntas.
    with conn.transaction():
        with conn.cursor() as cursor:

            # Consultar la posicion confirmada.
            cursor.execute(
                """
                SELECT last_sequence_number
                FROM analytics.kinesis_checkpoints
                WHERE stream_name = %s
                  AND shard_id = %s
                FOR UPDATE
                """,
                (KINESIS_STREAM, shard_id),
            )

            previous = cursor.fetchone()

            if (
                previous is not None
                and int(sequence_number) <= int(previous[0])
            ):
                return False

            # Guardar el evento sin duplicar su secuencia.
            # ni su identificador de transaccion.
            cursor.execute(
                """
                INSERT INTO analytics.kinesis_events (
                    stream_name,
                    shard_id,
                    sequence_number,
                    transaction_id,
                    payload,
                    event_time,
                    approximate_arrival_timestamp
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                (
                    KINESIS_STREAM,
                    shard_id,
                    sequence_number,
                    transaction_id,
                    Jsonb(event),
                    event_time,
                    approximate_arrival_timestamp,
                ),
            )

            inserted = cursor.rowcount == 1

            # ============================================================
            # INYECCION DE FALLO CONTROLADO PARA PRUEBAS
            # ============================================================

            if simulate_failure and inserted:
                raise RuntimeError(
                    "FALLO_SIMULADO: interrupcion antes del checkpoint"
                )


            # Confirmar la posicion sin retroceder.
            cursor.execute(
                """
                INSERT INTO analytics.kinesis_checkpoints (
                    stream_name,
                    shard_id,
                    last_sequence_number
                )
                VALUES (%s, %s, %s)
                ON CONFLICT (stream_name, shard_id)
                DO UPDATE SET
                    last_sequence_number =
                        EXCLUDED.last_sequence_number,
                    updated_at = NOW()
                WHERE
                    analytics.kinesis_checkpoints
                        .last_sequence_number::numeric
                    < EXCLUDED.last_sequence_number::numeric
                """,
                (KINESIS_STREAM, shard_id, sequence_number),
            )

    return inserted

# ============================================================
# 10. VERIFICACION DE CONEXIONES
# ============================================================

def main():
    validate_local_environment()

    kinesis = create_kinesis_client()

    response = kinesis.describe_stream_summary(
        StreamName=KINESIS_STREAM
    )

    summary = response["StreamDescriptionSummary"]

    print("Kinesis:", summary["StreamStatus"])
    print("Stream:", KINESIS_STREAM)

    shards = list_stream_shards(kinesis)

    print("Shards detectados:", len(shards))

    for shard_id in shards:
        print(" -", shard_id)

    with create_postgres_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT current_user, current_database()"
            )
            user, database = cursor.fetchone()
            print("\nEstado de checkpoints:")

        for shard_id in shards:
            checkpoint = get_last_checkpoint(conn, shard_id)

            iterator, iterator_type = create_shard_iterator(
                kinesis,
                shard_id,
                checkpoint
            )

            print(
                f" - {shard_id}: "
                f"estrategia={iterator_type}, "
                f"iterador creado correctamente"
            )

            # Leer un lote de hasta 100 registros del shard.
            response = kinesis.get_records(
                ShardIterator=iterator,
                Limit=100
            )

            records = response.get("Records", [])

            print(f"   Registros leidos: {len(records)}")

            # Validar todos los eventos recuperados.
            valid_events = []

            for record in records:
                event = parse_kinesis_record(record)
                valid_events.append(event)

            print(f"   Eventos JSON validos: {len(valid_events)}")


            # ============================================================
            # PERSISTIR EVENTOS Y CHECKPOINTS
            # ============================================================

            inserted_count = 0

            for record, event in zip(records, valid_events, strict=True):

                inserted = persist_valid_record(
                    conn,
                    shard_id,
                    record,
                    event
                )

                if inserted:
                    inserted_count += 1

            print(f"   Eventos nuevos guardados: {inserted_count}")


            # Mostrar solamente metadatos, no el contenido del evento.
            if records:
                print(
                    "   Ultima secuencia observada:",
                    records[-1]["SequenceNumber"]
                )


    print("PostgreSQL conectado:", database)
    print("Usuario:", user)
    print("Conexiones locales verificadas correctamente")


if __name__ == "__main__":
    main()