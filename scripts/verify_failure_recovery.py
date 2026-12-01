
# ============================================================
# PRE-ENTREGA 06 - DATA ENGINEERING
# PRUEBA DE FALLO Y RECUPERACION POSTGRESQL
# ============================================================

import json
import sys
import time

from pathlib import Path


# ============================================================
# RESOLUCION DE MODULOS DEL PROYECTO
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(
    0,
    str(PROJECT_ROOT / "producer")
)

sys.path.insert(
    0,
    str(PROJECT_ROOT / "ingest-consumer")
)


# ============================================================
# IMPORTACION DE COMPONENTES DEL PIPELINE
# ============================================================

from producer_flink import generate_event, validate_event

from consumer_kinesis_postgres import (
    KINESIS_STREAM,
    create_kinesis_client,
    create_postgres_connection,
    create_shard_iterator,
    get_last_checkpoint,
    parse_kinesis_record,
    persist_valid_record,
)


def count_events(conn, shard_id):
    """Contar eventos persistidos en un shard."""

    with conn.cursor() as cursor:
        cursor.execute(
            """
            SELECT COUNT(sequence_number)
            FROM analytics.kinesis_events
            WHERE stream_name = %s
              AND shard_id = %s
            """,
            (KINESIS_STREAM, shard_id),
        )
        return cursor.fetchone()[0]


def find_record(kinesis, shard_id, checkpoint, target_sequence):
    """Recuperar el evento publicado desde Kinesis."""

    iterator, _ = create_shard_iterator(
        kinesis, shard_id, checkpoint
    )

    for _ in range(15):
        response = kinesis.get_records(
            ShardIterator=iterator,
            Limit=100,
        )

        for record in response.get("Records", []):
            if record["SequenceNumber"] == target_sequence:
                return record

        iterator = response.get("NextShardIterator")

        if not iterator:
            break

        time.sleep(0.5)

    raise RuntimeError(
        "No se encontro el evento publicado en Kinesis"
    )


def main():
    print("=== PRUEBA DE RECUPERACION ANTE FALLOS ===")

    kinesis = create_kinesis_client()

    # Generar un evento de prueba reutilizando el productor.
    event = generate_event()

    # Alinear el evento de prueba con el contrato Lakehouse.
    event["event_type"] = "PURCHASE"

    if not validate_event(event):
        raise RuntimeError("Evento de prueba invalido")

    # Publicar en Kinesis LocalStack.
    response = kinesis.put_record(
        StreamName=KINESIS_STREAM,
        Data=json.dumps(event).encode("utf-8"),
        PartitionKey=event["transaction_id"],
        ExplicitHashKey="0",
    )

    shard_id = response["ShardId"]
    sequence = response["SequenceNumber"]

    print("\nEvento publicado en:", shard_id)

    with create_postgres_connection() as conn:

        checkpoint_before = get_last_checkpoint(
            conn, shard_id
        )
        count_before = count_events(conn, shard_id)

        # Leer el evento realmente publicado.
        record = find_record(
            kinesis, shard_id, checkpoint_before, sequence
        )
        parsed_event = parse_kinesis_record(record)

        print("Evento recuperado desde Kinesis: OK")
        print("Registros iniciales:", count_before)

        # ====================================================
        # PRUEBA 1: FALLO ANTES DEL COMMIT
        # ====================================================

        print("\n--- PRUEBA 1: FALLO SIMULADO ---")

        try:
            persist_valid_record(
                conn,
                shard_id,
                record,
                parsed_event,
                simulate_failure=True,
            )

        except RuntimeError as exc:
            if "FALLO_SIMULADO" not in str(exc):
                raise

            print("Fallo controlado detectado: OK")
        else:
            raise RuntimeError(
                "No se produjo el fallo esperado"
            )

        count_after_failure = count_events(conn, shard_id)
        checkpoint_after_failure = get_last_checkpoint(
            conn, shard_id
        )

        rollback_ok = (
            count_after_failure == count_before
            and checkpoint_after_failure == checkpoint_before
        )

        print("Rollback correcto:", rollback_ok)
        print("Checkpoint sin cambios:",
              checkpoint_after_failure == checkpoint_before)

        if not rollback_ok:
            raise RuntimeError(
                "FALLO: transaccion inconsistente"
            )

        # ====================================================
        # PRUEBA 2: REINTENTO EXITOSO
        # ====================================================

        print("\n--- PRUEBA 2: RECUPERACION ---")

        inserted = persist_valid_record(
            conn,
            shard_id,
            record,
            parsed_event,
        )

        count_final = count_events(conn, shard_id)
        checkpoint_final = get_last_checkpoint(
            conn, shard_id
        )

        recovery_ok = (
            inserted
            and count_final == count_before + 1
            and checkpoint_final == sequence
        )

        print("Evento insertado:", inserted)
        print("Registros finales:", count_final)
        print("Checkpoint actualizado:",
              checkpoint_final == sequence)
        print("Recuperacion correcta:", recovery_ok)

        if not recovery_ok:
            raise RuntimeError(
                "FALLO: recuperacion inconsistente"
            )

    print("\nPRUEBA DE FALLO Y RECUPERACION: OK")


if __name__ == "__main__":
    main()
