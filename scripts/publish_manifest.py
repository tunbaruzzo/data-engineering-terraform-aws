# ============================================================
# CAPSTONE - DATA ENGINEERING
# DUPLICADO EXACTO DE UN REGISTRO Y PUBLICACION DE UN MANIFIESTO
# ============================================================
#
# duplicate (sin red): copia exacta (mismos bytes y misma partition key) de un
#   registro de un manifiesto, marcada como case=duplicate, phase=recovery_dup.
#   Se uso para probar la deduplicacion despues de la recuperacion de Flink.
# publish: publica un manifiesto ya generado con la funcion publish() del
#   productor, que conserva todos sus controles (proyecto no historico,
#   --confirm-publish, entorno AWS aislado, LocalStack del proyecto saludable en
#   el puerto indicado, cuenta STS local, stream ACTIVE, registro nuevo con 'x'
#   y SIN reintentos). Exige ademas la huella esperada del manifiesto antes de
#   cualquier operacion de red. Nunca reenviar automaticamente: ante un error,
#   revisar el registro de publicacion.
#
# Uso:
#   python -I -B scripts/publish_manifest.py duplicate --manifest <lote-01>/manifest.jsonl \
#     --transaction-id <id> --source-label lote-01 --output <lote-02>/manifest-dup-lote01.jsonl
#   python -I -B scripts/publish_manifest.py publish --manifest <dup.jsonl> \
#     --expect-fingerprint <sha256> --project <proyecto> --localstack-port <puerto> \
#     --publish-log <archivo nuevo> --confirm-publish

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "producer"))

import capstone_producer as producer  # noqa: E402

DUPLICATE_PHASE = "recovery_dup"


def read_manifest(path):
    with open(path, encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


def duplicate_record(records, transaction_id, source_label):
    """Copia exacta del primer registro valido con ese transaction_id."""
    matches = [r for r in records if r.get("transaction_id") == transaction_id
               and not r["case"].startswith("invalid")]
    if not matches:
        raise ValueError(f"transaction_id {transaction_id} sin registro valido en el manifiesto")
    original = matches[0]
    return {
        "seq": 0, "case": "duplicate", "phase": DUPLICATE_PHASE,
        "partition_key": original["partition_key"], "hash_half": original["hash_half"],
        "transaction_id": original["transaction_id"], "event_time": original["event_time"],
        "data": original["data"], "duplicate_of": original["transaction_id"],
        "source": f"{source_label} seq {original['seq']}",
    }


def checked_records(path, expect_fingerprint):
    records = read_manifest(path)
    if not records:
        raise ValueError("Manifiesto vacio")
    fingerprint = producer.batch_fingerprint(records)
    if fingerprint != expect_fingerprint:
        raise ValueError(f"Huella {fingerprint} distinta de la esperada: no se publica")
    return records, fingerprint


def publish_args(args):
    return argparse.Namespace(
        localstack_port=args.localstack_port, project=args.project, confirm_publish=args.confirm_publish,
        phase="all", expect_fingerprint=None, allow_invalid=args.allow_invalid, send_interval_ms=0,
        publish_log=args.publish_log, region=args.region, stream=args.stream)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Duplicado exacto y publicacion de un manifiesto")
    sub = parser.add_subparsers(dest="command", required=True)
    dup = sub.add_parser("duplicate", help="Genera el manifiesto de un duplicado exacto (sin red)")
    dup.add_argument("--manifest", required=True)
    dup.add_argument("--transaction-id", required=True)
    dup.add_argument("--source-label", required=True, help="Etiqueta del lote de origen, p. ej. lote-01")
    dup.add_argument("--output", required=True, help="Archivo nuevo (no se sobrescribe)")
    pub = sub.add_parser("publish", help="Publica un manifiesto con los controles del productor")
    pub.add_argument("--manifest", required=True)
    pub.add_argument("--expect-fingerprint", required=True)
    pub.add_argument("--project", required=True)
    pub.add_argument("--localstack-port", required=True, type=int)
    pub.add_argument("--publish-log", required=True, help="Archivo nuevo de registro")
    pub.add_argument("--confirm-publish", action="store_true")
    pub.add_argument("--allow-invalid", action="store_true")
    pub.add_argument("--region", default="us-east-1")
    pub.add_argument("--stream", default="data-engineering-local-stream")
    args = parser.parse_args(argv)
    try:
        if args.command == "duplicate":
            record = duplicate_record(read_manifest(args.manifest), args.transaction_id, args.source_label)
            with open(args.output, "x", encoding="utf-8") as handle:
                handle.write(json.dumps(record, ensure_ascii=False) + "\n")
            print(f"Duplicado generado; huella {producer.batch_fingerprint([record])}")
            return 0
        if not args.confirm_publish:
            raise ValueError("publish requiere --confirm-publish")
        records, fingerprint = checked_records(args.manifest, args.expect_fingerprint)
        sent = producer.publish(records, publish_args(args))
        print(f"MODO PUBLISH: eventos publicados: {sent} | huella {fingerprint}")
        return 0
    except (ValueError, RuntimeError, FileExistsError, KeyError, json.JSONDecodeError) as exc:
        print(f"[BLOQUEO] {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
