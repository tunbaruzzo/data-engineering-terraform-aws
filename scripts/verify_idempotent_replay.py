
# ============================================================
# PRE-ENTREGA 06 - DATA ENGINEERING
# PRUEBA DE REPROCESAMIENTO IDEMPOTENTE
# ============================================================

import sys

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

from consumer_kinesis_postgres import (
    KINESIS_STREAM,
    create_kinesis_client,
    create_postgres_connection,
    list_stream_shards,
    get_last_checkpoint,
    create_shard_iterator,
    parse_kinesis_record,
    persist_valid_record,
)


def count_events(conn, shard_id):
    """Contar eventos persistidos por shard."""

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


def main():

    print("=== PRUEBA DE IDEMPOTENCIA ===")

    kinesis = create_kinesis_client()
    shards = list_stream_shards(kinesis)

    if len(shards) != 2:
        raise RuntimeError(
            "Se esperaban dos shards para esta prueba"
        )

    validated_shards = 0

    with create_postgres_connection() as conn:

        for shard_id in shards:

            print(f"\nShard: {shard_id}")

            # Recuperar checkpoint existente.
            checkpoint_before = get_last_checkpoint(
                conn, shard_id
            )

            if checkpoint_before is None:
                print("Shard sin checkpoint: se omite la prueba")
                continue

            # Leer deliberadamente desde el inicio.
            iterator, strategy = create_shard_iterator(
                kinesis,
                shard_id,
                checkpoint=None,
            )

            response = kinesis.get_records(
                ShardIterator=iterator,
                Limit=100,
            )

            # Seleccionar el registro ya confirmado.
            matches = [
                record
                for record in response.get("Records", [])
                if record["SequenceNumber"]
                == checkpoint_before
            ]

            if len(matches) != 1:
                raise RuntimeError(
                    "No se encontro el evento confirmado "
                    f"en {shard_id}"
                )

            record = matches[0]
            event = parse_kinesis_record(record)

            before = count_events(conn, shard_id)

            # Reprocesar utilizando la funcion real.
            inserted = persist_valid_record(
                conn,
                shard_id,
                record,
                event,
            )

            after = count_events(conn, shard_id)

            checkpoint_after = get_last_checkpoint(
                conn, shard_id
            )

            print("Estrategia:", strategy)
            print("Registros antes:", before)
            print("Registro nuevo insertado:", inserted)
            print("Registros despues:", after)
            print(
                "Checkpoint sin cambios:",
                checkpoint_before == checkpoint_after,
            )

            # Validaciones obligatorias.
            if (
                inserted
                or before != after
                or checkpoint_before != checkpoint_after
            ):
                raise RuntimeError(
                    f"Fallo de idempotencia: {shard_id}"
                )

            print("Idempotencia validada: OK")

            validated_shards += 1

    if validated_shards == 0:
        raise RuntimeError(
            "No se valido la idempotencia en ningun shard"
        )

    print(f"\nShards validados: {validated_shards}/{len(shards)}")
    print("PRUEBA COMPLETADA CORRECTAMENTE")


if __name__ == "__main__":
    main()
