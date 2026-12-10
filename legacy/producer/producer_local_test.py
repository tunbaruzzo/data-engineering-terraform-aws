
# ============================================================
# PRE-ENTREGA 06 - DATA ENGINEERING
# PRODUCTOR DE PRUEBA PARA KINESIS LOCALSTACK
# ============================================================

# HISTORICO (trasladado desde producer/ en el Capstone): guarda
# fija del perfil 4566 y del stream de la Pre-entrega 06.
# Reemplazado por producer/capstone_producer.py (puerto por
# laboratorio, ambos shards, manifiesto con huella).

import json
import os
import sys
from pathlib import Path

import boto3
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Reutilizar generacion y validacion existentes.
sys.path.insert(0, str(PROJECT_ROOT / "producer"))

from producer_flink import generate_event, validate_event  # noqa: E402


# ============================================================
# 1. CONFIGURACION LOCAL
# ============================================================

load_dotenv(PROJECT_ROOT / ".env")

ENDPOINT = os.getenv("KINESIS_ENDPOINT_URL")
STREAM = os.getenv("KINESIS_STREAM_NAME")
REGION = os.getenv("KINESIS_REGION")


def main():

    # Impedir conexiones accidentales a AWS real.
    if ENDPOINT != "http://127.0.0.1:4566":
        raise ValueError("Endpoint LocalStack no autorizado")

    if STREAM != "data-engineering-local-stream":
        raise ValueError("Stream local no autorizado")

    if REGION != "us-east-1":
        raise ValueError("Region local no autorizada")

    client = boto3.client(
        "kinesis",
        endpoint_url=ENDPOINT,
        region_name=REGION,
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )

    # Valores extremos del rango de hash de Kinesis.
    # Buscamos enviar un registro a cada shard.
    hash_keys = [
        "0",
        str(2**128 - 1),
    ]

    for hash_key in hash_keys:

        event = generate_event()

        # Alinear el evento con el contrato Lakehouse.
        event["event_type"] = "PURCHASE"

        if not validate_event(event):
            raise ValueError("Evento generado no valido")

        response = client.put_record(
            StreamName=STREAM,
            Data=json.dumps(event).encode("utf-8"),
            PartitionKey=event["transaction_id"],
            ExplicitHashKey=hash_key,
        )

        print("Evento publicado correctamente")
        print("Shard:", response["ShardId"])
        print("Secuencia:", response["SequenceNumber"])
        print("-" * 40)

    print("Prueba de publicacion finalizada")


if __name__ == "__main__":
    main()
