# ============================================================
# CAPSTONE - DATA ENGINEERING
# VERIFICACION DE BRONZE POR CONTENIDO Y MULTIPLICIDAD
# ============================================================
#
# Compara los objetos de S3 Bronze (Firehose) con los registros publicados
# segun uno o mas manifiestos. Firehose concatena los registros sin
# delimitador y el lote puede incluir JSON invalido o truncado, por lo que no
# se separa decodificando JSON: cada objeto se segmenta por coincidencia
# EXACTA con los registros esperados.
#
# Resultado OK solo si:
# - cada objeto admite exactamente UNA segmentacion (si hay mas de una, el
#   objeto es AMBIGUO y la coincidencia no se da por demostrada);
# - ningun objeto contiene bytes no reconocidos;
# - el multiconjunto encontrado es igual al esperado (sin faltantes ni
#   sobrantes; un sobrante de un registro esperado indica posible duplicacion
#   de entrega).
#
# Lectura local aislada: endpoint de loopback, credenciales ficticias y
# LocalStack del proyecto verificado con los controles del productor.
#
# Uso:
#   python -I -B scripts/verify_bronze.py --project <proyecto> --localstack-port <puerto> \
#     --manifest <lote>/manifest.jsonl [--manifest ...] [--phase main ...] [--output <json nuevo>]
# Salida: 0 = OK; 1 = diferencias, ambiguedad o contenido no reconocido; 2 = error.

import argparse
import collections
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "producer"))

import capstone_producer as producer  # noqa: E402

EXCERPT = 80


def expected_records(manifests, phases=None):
    counter = collections.Counter()
    for path in manifests:
        with open(path, encoding="utf-8") as handle:
            for line in handle:
                if line.strip():
                    record = json.loads(line)
                    if phases is None or record["phase"] in phases:
                        counter[record["data"]] += 1
    return counter


def segment(body, candidates):
    """Segmentaciones de body con registros de candidates.

    Devuelve (cantidad, segmentos, desplazamiento_no_reconocido):
    cantidad 0, 1 o 2 (2 = dos o mas, ambiguo); segmentos de una segmentacion
    cuando existe; desplazamiento del primer byte que ninguna segmentacion
    alcanza a cubrir cuando no existe.
    """
    size = len(body)
    ways = [0] * (size + 1)
    nxt = [None] * (size + 1)
    ways[size] = 1
    for i in range(size - 1, -1, -1):
        total = 0
        for record in candidates:
            if body.startswith(record, i) and ways[i + len(record)]:
                total += ways[i + len(record)]
                if nxt[i] is None:
                    nxt[i] = record
                if total >= 2:
                    break
        ways[i] = min(total, 2)
    if ways[0] == 0:
        reachable, frontier = {0}, [0]
        while frontier:
            i = frontier.pop()
            for record in candidates:
                j = i + len(record)
                if body.startswith(record, i) and j not in reachable:
                    reachable.add(j)
                    frontier.append(j)
        return 0, [], max(reachable)
    pieces, i = [], 0
    while i < size:
        pieces.append(nxt[i])
        i += len(nxt[i])
    return ways[0], pieces, None


def verify(expected, objects):
    """objects: lista de (clave, cuerpo). Devuelve el informe (dict)."""
    candidates = sorted(expected, key=len, reverse=True)
    found = collections.Counter()
    ambiguous, unrecognized = [], []
    for key, body in objects:
        ways, pieces, offset = segment(body, candidates)
        if ways == 0:
            unrecognized.append({"key": key, "offset": offset, "excerpt": body[offset:offset + EXCERPT]})
        elif ways > 1:
            ambiguous.append(key)
        else:
            found.update(pieces)
    missing = expected - found
    extra = found - expected
    ok = not (missing or extra or ambiguous or unrecognized)
    return {
        "objects": len(objects),
        "expected_records": sum(expected.values()),
        "matched_records": sum(found.values()),
        "missing": sum(missing.values()),
        "extra_multiplicity": sum(extra.values()),
        "extra_detail": [{"excerpt": r[:EXCERPT], "count": n} for r, n in extra.items()],
        "missing_detail": [{"excerpt": r[:EXCERPT], "count": n} for r, n in missing.items()],
        "ambiguous_objects": ambiguous,
        "unrecognized_objects": unrecognized,
        "expected_bytes": sum(len(r.encode("utf-8")) * n for r, n in expected.items()),
        "bronze_bytes": sum(len(b.encode("utf-8")) for _, b in objects),
        "status": "OK" if ok else "DIFERENCIAS",
    }


def read_bronze(project, port, bucket, prefix, region):
    endpoint = producer.local_endpoint(port)
    producer.check_project(project)
    producer.isolate_environment(os.environ, endpoint, region)
    producer.check_localstack_container(project, port)
    import boto3
    from botocore.config import Config

    s3 = boto3.Session(aws_access_key_id="test", aws_secret_access_key="test", region_name=region).client(
        "s3", endpoint_url=endpoint,
        config=Config(connect_timeout=5, read_timeout=15, retries={"total_max_attempts": 1, "mode": "standard"}))
    objects = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            body = s3.get_object(Bucket=bucket, Key=item["Key"])["Body"].read().decode("utf-8")
            objects.append((item["Key"], body))
    return objects


def main(argv=None):
    parser = argparse.ArgumentParser(description="Bronze vs manifiestos por contenido y multiplicidad")
    parser.add_argument("--project", required=True)
    parser.add_argument("--localstack-port", required=True, type=int)
    parser.add_argument("--manifest", action="append", required=True)
    parser.add_argument("--phase", action="append", help="Limitar a estas fases (repetible)")
    parser.add_argument("--bucket", default="lakehouse")
    parser.add_argument("--prefix", default="bronze/")
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--output", help="Archivo JSON nuevo con el informe (no se sobrescribe)")
    args = parser.parse_args(argv)
    try:
        expected = expected_records(args.manifest, set(args.phase) if args.phase else None)
        if not expected:
            raise ValueError("Ningun registro esperado con esos manifiestos y fases")
        report = verify(expected, read_bronze(args.project, args.localstack_port, args.bucket,
                                              args.prefix, args.region))
    except (ValueError, RuntimeError, OSError, json.JSONDecodeError) as exc:
        print(f"[BLOQUEO] {exc}", file=sys.stderr)
        return 2
    text = json.dumps(report, ensure_ascii=False, indent=2)
    if args.output:
        with open(args.output, "x", encoding="utf-8") as handle:
            handle.write(text + "\n")
    print(text)
    return 0 if report["status"] == "OK" else 1


if __name__ == "__main__":
    sys.exit(main())
