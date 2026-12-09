# ============================================================
# PRODUCTOR CONSOLIDADO DEL CAPSTONE - DATA ENGINEERING
# ============================================================
# Genera lotes deterministas de transacciones (PURCHASE y REFUND) con
# casos controlados: duplicados, fuera de orden, tardios e invalidos.
#
# Modos:
#   generate  Genera y valida el lote sin conexiones de red. Opcionalmente
#             escribe un archivo JSONL nuevo (nunca sobrescribe).
#   publish   Publica en Kinesis de un laboratorio LocalStack verificado.
#             Requiere --confirm-publish. Sin reintentos automaticos.
#
# Aislamiento (publish): endpoint construido como http://127.0.0.1:<puerto>
# (no se acepta un endpoint libre), proyecto no protegido, contenedor
# LocalStack del proyecto unico, saludable y publicado en ese puerto,
# credenciales ficticias explicitas, sin perfiles ni archivos AWS del
# usuario, sin metadata EC2 y cuenta STS 000000000000.
#
# El contrato de eventos se valida con common/event_contract.py, el mismo que
# usa el consumidor PostgreSQL y equivalente a EventContract.java (Flink).
#
# Cierre de ventanas (--close-window): agrega eventos validos de avance
# temporal (caso "advance"), posteriores al final de la ultima ventana
# objetivo mas el watermark y el margen, con partition keys elegidas para
# caer en ambas mitades del espacio de hash (ambos shards). Cada registro
# lleva su fase de publicacion:
#   main          validos, duplicados y fuera de orden
#   advance       eventos de avance temporal (cierran las ventanas objetivo)
#   late_invalid  tardios e invalidos (se envian despues de verificar el watermark)
# Los eventos de avance cuentan como publicados (Kinesis, Bronze, PostgreSQL)
# pero quedan fuera de las ventanas objetivo de conciliacion.
# ============================================================

import argparse
import hashlib
import json
import os
import random
import re
import subprocess
import sys
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common import event_contract  # noqa: E402


STREAM_DEFAULT = "data-engineering-local-stream"
REGION_DEFAULT = "us-east-1"
LOCAL_ACCOUNT = "000000000000"
PROJECT_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]*$")

# Laboratorios historicos: se conservan y no reciben eventos nuevos.
PROTECTED_PROJECTS = frozenset({
    "data-engineering-capstone",
    "data-engineering-capstone-clean",
    "data-engineering-pre05",
    "data-engineering-local",
    "data-engineering-capstone-final",
    "data-engineering-capstone-rebuild",
})

# Espacio de nombres fijo: el mismo (semilla, indice) produce el mismo UUID.
ID_NAMESPACE = uuid.UUID("6f1d3c52-8a8e-4c55-9a43-2f0b5e7c9d11")

INVALID_KINDS = (
    "malformed_json",
    "missing_field",
    "unknown_event_type",
    "negative_amount",
    "naive_timestamp",
    "non_uuid_id",
    "wrong_currency",
)

VALID_CASES = ("valid", "duplicate", "out_of_order", "late", "advance")

# Fase de publicacion de cada caso (ver encabezado).
PHASE_OF_CASE = {
    "valid": "main",
    "duplicate": "main",
    "out_of_order": "main",
    "advance": "advance",
    "late": "late_invalid",
    "invalid": "late_invalid",
}
PHASES = ("main", "advance", "late_invalid")

FORBIDDEN_AWS_VARS = (
    "AWS_PROFILE",
    "AWS_DEFAULT_PROFILE",
    "AWS_SESSION_TOKEN",
    "AWS_SECURITY_TOKEN",
    "AWS_ROLE_ARN",
    "AWS_ROLE_SESSION_NAME",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
)

PROXY_VARS = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy")


# ============================================================
# 1. CONFIGURACION DEL LOTE
# ============================================================

@dataclass(frozen=True)
class GenerationConfig:
    count: int = 20
    seed: int = 42
    base_time: datetime = datetime(2026, 1, 1, tzinfo=timezone.utc)
    interval_ms: int = 1000
    refund_ratio: float = 0.3
    duplicates: int = 0
    out_of_order: int = 0
    late: int = 0
    invalid: int = 0
    # Parametros temporales provisorios: deben coincidir con el job Flink.
    window_seconds: int = 60
    watermark_seconds: int = 10
    late_margin_seconds: int = 5
    partition_key: str = "transaction_id"
    fixed_partition_key: str = "capstone-fixed"
    users: int = 50
    min_amount: float = 10.0
    max_amount: float = 5000.0
    close_window: bool = False
    advance_per_shard: int = 1

    def check(self):
        if not 1 <= self.count <= 100000:
            raise ValueError("count debe estar entre 1 y 100000")
        for name in ("duplicates", "out_of_order", "late", "invalid"):
            if not 0 <= getattr(self, name) <= self.count:
                raise ValueError(f"{name} debe estar entre 0 y count")
        if self.base_time.tzinfo is None or self.base_time.utcoffset() != timedelta(0):
            raise ValueError("base_time debe estar en UTC")
        if self.interval_ms < 1:
            raise ValueError("interval_ms debe ser positivo")
        if not 0.0 <= self.refund_ratio <= 1.0:
            raise ValueError("refund_ratio debe estar entre 0 y 1")
        if self.window_seconds < 1 or self.watermark_seconds < 0 or self.late_margin_seconds < 0:
            raise ValueError("ventana, watermark y margen deben ser no negativos (ventana >= 1)")
        if self.out_of_order and self.watermark_seconds < 1:
            raise ValueError("out_of_order requiere watermark_seconds >= 1")
        if self.partition_key not in ("transaction_id", "user_id", "fixed"):
            raise ValueError("partition_key debe ser transaction_id, user_id o fixed")
        if not self.fixed_partition_key or len(self.fixed_partition_key) > 256:
            raise ValueError("fixed_partition_key invalida")
        if self.users < 1:
            raise ValueError("users debe ser positivo")
        if not 0.01 <= self.min_amount <= self.max_amount <= 50000:
            raise ValueError("importes fuera del contrato (0.01 a 50000)")
        if not 1 <= self.advance_per_shard <= 100:
            raise ValueError("advance_per_shard debe estar entre 1 y 100")


def format_ts(value):
    # ISO 8601 con desplazamiento explicito: compatible con
    # OffsetDateTime.parse (Flink) y datetime.fromisoformat (consumidor).
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds")


def parse_ts(value):
    return datetime.fromisoformat(value)


def is_contract_event(event):
    """Contrato comun de las ramas (common/event_contract.py, equivalente a
    EventContract.java): validate_event historico mas UUID de transaction_id."""
    return event_contract.check_event(event).valid


def window_bounds_ms(timestamp_ms, window_seconds):
    """Ventana tumbling alineada a epoch (igual que Flink, offset 0)."""
    size = window_seconds * 1000
    start = (timestamp_ms // size) * size
    return start, start + size


def to_ms(value):
    return (value - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(milliseconds=1)


def from_ms(value):
    return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=value)


# ============================================================
# 2. GENERACION DETERMINISTA
# ============================================================

def _new_event(cfg, rng, index, event_time):
    return {
        "transaction_id": str(uuid.uuid5(ID_NAMESPACE, f"{cfg.seed}:{index}")),
        "user_id": f"user_{rng.randint(1, cfg.users):04d}",
        "event_type": "REFUND" if rng.random() < cfg.refund_ratio else "PURCHASE",
        "amount": round(rng.uniform(cfg.min_amount, cfg.max_amount), 2),
        "currency": "ARS",
        "timestamp": format_ts(event_time),
    }


def _prefix_max_time(items, position):
    times = [parse_ts(i["event"]["timestamp"]) for i in items[:position]
             if i["case"] in ("valid", "duplicate", "out_of_order")]
    return max(times)


def _corrupt(event, kind):
    bad = dict(event)
    if kind == "malformed_json":
        text = json.dumps(bad, separators=(",", ":"))
        return None, text[: len(text) // 2]
    if kind == "missing_field":
        del bad["timestamp"]
    elif kind == "unknown_event_type":
        bad["event_type"] = "CHARGEBACK"
    elif kind == "negative_amount":
        bad["amount"] = -abs(bad["amount"])
    elif kind == "naive_timestamp":
        bad["timestamp"] = bad["timestamp"][:23]
    elif kind == "non_uuid_id":
        bad["transaction_id"] = "txn-" + bad["transaction_id"][:8]
    elif kind == "wrong_currency":
        bad["currency"] = "USD"
    return bad, None


def generate_batch(cfg):
    """Devuelve la lista ordenada de registros a publicar con sus metadatos."""
    cfg.check()
    rng = random.Random(cfg.seed)
    step = timedelta(milliseconds=cfg.interval_ms)
    items = [{"case": "valid", "event": _new_event(cfg, rng, i, cfg.base_time + i * step)}
             for i in range(cfg.count)]
    next_index = cfg.count

    # Duplicado exacto (mismo transaction_id y contenido) posterior al original.
    for _ in range(cfg.duplicates):
        sources = [n for n, i in enumerate(items) if i["case"] == "valid"]
        src = rng.choice(sources)
        pos = rng.randint(src + 1, len(items))
        items.insert(pos, {"case": "duplicate", "event": dict(items[src]["event"]),
                           "duplicate_of": items[src]["event"]["transaction_id"]})

    # Fuera de orden: anterior al maximo previo, pero dentro del limite de desorden.
    for _ in range(cfg.out_of_order):
        pos = rng.randint(2, len(items)) if len(items) > 1 else 1
        reference = _prefix_max_time(items, pos)
        delay_ms = rng.randint(1, cfg.watermark_seconds * 1000 - 1) if cfg.watermark_seconds > 0 else 0
        event = _new_event(cfg, rng, next_index, reference - timedelta(milliseconds=delay_ms))
        next_index += 1
        items.insert(pos, {"case": "out_of_order", "event": event, "delay_ms": delay_ms})

    # Tardio: su ventana ya cerro respecto del maximo previo de la secuencia
    # (ts <= maximo - watermark - ventana - margen).
    for _ in range(cfg.late):
        pos = rng.randint(max(1, len(items) // 2), len(items))
        reference = _prefix_max_time(items, pos)
        lag = timedelta(seconds=cfg.watermark_seconds + cfg.window_seconds + cfg.late_margin_seconds)
        event = _new_event(cfg, rng, next_index, reference - lag)
        next_index += 1
        items.insert(pos, {"case": "late", "event": event, "lag_seconds": lag.total_seconds()})

    # Invalidos: tipos rotativos, cada uno incumple una regla del contrato.
    for n in range(cfg.invalid):
        kind = INVALID_KINDS[n % len(INVALID_KINDS)]
        pos = rng.randint(0, len(items))
        reference = _prefix_max_time(items, max(pos, 1))
        base = _new_event(cfg, rng, next_index, reference)
        next_index += 1
        bad, raw = _corrupt(base, kind)
        items.insert(pos, {"case": "invalid", "invalid_kind": kind, "event": bad, "raw": raw,
                           "key_source": base})

    # Avance temporal: al final del lote, posterior a la ultima ventana objetivo
    # mas watermark y margen; una partition key por mitad del espacio de hash.
    if cfg.close_window:
        advance_ms = advance_time_ms(items, cfg)
        for half in ("lower", "upper"):
            for k in range(cfg.advance_per_shard):
                tid = _advance_id(cfg.seed, half, k)
                event = _new_event(cfg, rng, next_index, from_ms(advance_ms + k))
                next_index += 1
                event["transaction_id"] = tid
                items.append({"case": "advance", "event": event, "target_half": half})

    records = []
    for seq, item in enumerate(items):
        event = item["event"]
        source = item.get("key_source") or event
        if item["case"] == "advance":
            # Siempre por su transaction_id: elegido para caer en la mitad buscada.
            key = source["transaction_id"]
        elif cfg.partition_key == "transaction_id":
            key = source["transaction_id"]
        elif cfg.partition_key == "user_id":
            key = source["user_id"]
        else:
            key = cfg.fixed_partition_key
        data = item["raw"] if item.get("raw") is not None else json.dumps(event, separators=(",", ":"))
        record = {
            "seq": seq,
            "case": item["case"],
            "phase": PHASE_OF_CASE[item["case"]],
            "partition_key": key,
            "hash_half": hash_half(key),
            "transaction_id": source["transaction_id"],
            "event_time": source["timestamp"],
            "data": data,
        }
        for extra in ("invalid_kind", "duplicate_of", "delay_ms", "lag_seconds", "target_half"):
            if extra in item:
                record[extra] = item[extra]
        records.append(record)
    return records


def target_bounds_ms(items_or_records, cfg):
    """Ventanas objetivo: desde la ventana del primer evento de la fase main
    hasta el fin de la ventana de su ultimo evento (valid, duplicate, out_of_order)."""
    times = []
    for i in items_or_records:
        if i["case"] in ("valid", "duplicate", "out_of_order"):
            ts = i["event"]["timestamp"] if "event" in i else json.loads(i["data"])["timestamp"]
            times.append(to_ms(parse_ts(ts)))
    first_start, _ = window_bounds_ms(min(times), cfg.window_seconds)
    _, last_end = window_bounds_ms(max(times), cfg.window_seconds)
    return first_start, last_end


def advance_time_ms(items_or_records, cfg):
    # Un evento con ts >= fin + watermark lleva el watermark (ts - watermark - 1 ms)
    # hasta fin - 1 ms o mas: Flink cierra la ventana. El margen agrega holgura.
    _, last_end = target_bounds_ms(items_or_records, cfg)
    return last_end + (cfg.watermark_seconds + cfg.late_margin_seconds) * 1000


def _advance_id(seed, half, k):
    # UUID determinista cuya partition key cae en la mitad pedida del hash.
    attempt = 0
    while True:
        tid = str(uuid.uuid5(ID_NAMESPACE, f"{seed}:advance:{half}:{k}:{attempt}"))
        if hash_half(tid) == half:
            return tid
        attempt += 1


def batch_fingerprint(records):
    """Huella del lote: permite publicar cada fase sobre el mismo lote regenerado."""
    digest = hashlib.sha256()
    for r in records:
        digest.update(f"{r['seq']}|{r['phase']}|{r['partition_key']}|{r['data']}\n".encode("utf-8"))
    return digest.hexdigest()


def hash_half(partition_key):
    # Kinesis asigna el shard por MD5 de la partition key (entero de 128 bits).
    # Con dos shards de rango uniforme: lower -> primer shard, upper -> segundo.
    value = int(hashlib.md5(partition_key.encode("utf-8")).hexdigest(), 16)
    return "lower" if value < 2 ** 127 else "upper"


# ============================================================
# 3. VALIDACION DEL LOTE (SIN RED)
# ============================================================

def validate_batch(records, cfg):
    """Comprueba que cada registro cumpla lo que su caso declara."""
    problems = []
    max_time = None
    by_id = {}
    for r in records:
        try:
            event = json.loads(r["data"])
        except json.JSONDecodeError:
            event = None
        contract_ok = is_contract_event(event)
        if r["case"] in VALID_CASES and not contract_ok:
            problems.append(f"seq {r['seq']}: caso {r['case']} no cumple el contrato")
        if r["case"] == "invalid" and contract_ok:
            problems.append(f"seq {r['seq']}: invalido {r['invalid_kind']} acepta el contrato")
        if not contract_ok:
            continue
        ts = parse_ts(event["timestamp"])
        if r["case"] == "duplicate":
            original = by_id.get(event["transaction_id"])
            if original is None or original != r["data"]:
                problems.append(f"seq {r['seq']}: duplicado sin original previo identico")
        elif r["case"] == "out_of_order":
            if not (max_time - timedelta(seconds=cfg.watermark_seconds) < ts < max_time):
                problems.append(f"seq {r['seq']}: fuera de orden fuera del limite de desorden")
        elif r["case"] == "late":
            limit = max_time - timedelta(seconds=cfg.watermark_seconds + cfg.window_seconds)
            if ts > limit:
                problems.append(f"seq {r['seq']}: tardio no supera watermark + ventana")
        elif r["case"] == "advance":
            _, last_end = target_bounds_ms(records, cfg)
            if to_ms(ts) < last_end + cfg.watermark_seconds * 1000:
                problems.append(f"seq {r['seq']}: avance no cierra la ultima ventana objetivo")
            if r["hash_half"] != r.get("target_half"):
                problems.append(f"seq {r['seq']}: avance fuera de la mitad de hash buscada")
        if r["case"] in ("valid", "out_of_order", "late", "advance"):
            if event["transaction_id"] in by_id:
                problems.append(f"seq {r['seq']}: transaction_id repetido no declarado")
            by_id[event["transaction_id"]] = r["data"]
        if r["case"] not in ("late", "advance"):
            max_time = ts if max_time is None or ts > max_time else max_time
    if cfg.close_window:
        halves = {r["hash_half"] for r in records if r["case"] == "advance"}
        if halves != {"lower", "upper"}:
            problems.append("avance temporal sin cobertura de ambas mitades de hash")
        last_main = max(r["seq"] for r in records if r["phase"] == "main")
        if any(r["seq"] < last_main for r in records if r["case"] == "advance"):
            problems.append("avance temporal intercalado antes de la fase main")
    return problems


def summarize(records, cfg):
    cases, types, halves = {}, {}, {}
    for r in records:
        label = r["case"] if r["case"] != "invalid" else f"invalid:{r['invalid_kind']}"
        cases[label] = cases.get(label, 0) + 1
        halves[r["hash_half"]] = halves.get(r["hash_half"], 0) + 1
        if r["case"] in VALID_CASES:
            etype = json.loads(r["data"])["event_type"]
            types[etype] = types.get(etype, 0) + 1
    unique = len({r["transaction_id"] for r in records if r["case"] in ("valid", "out_of_order", "late")})
    phases = {}
    for r in records:
        phases[r["phase"]] = phases.get(r["phase"], 0) + 1
    config = asdict(cfg)
    config["base_time"] = format_ts(cfg.base_time)
    first_start, last_end = target_bounds_ms(records, cfg)
    late_windows = sorted({window_bounds_ms(to_ms(parse_ts(r["event_time"])), cfg.window_seconds)[0]
                           for r in records if r["case"] == "late"})
    summary = {
        "records": len(records),
        "batch_fingerprint": batch_fingerprint(records),
        "unique_valid_transactions": unique,
        "cases": dict(sorted(cases.items())),
        "phases": {name: phases.get(name, 0) for name in PHASES},
        "event_types": dict(sorted(types.items())),
        "hash_halves_estimate": dict(sorted(halves.items())),
        # Ventanas objetivo de conciliacion [inicio, fin): solo eventos de la fase main.
        "target_windows": {"start": format_ts(from_ms(first_start)), "end": format_ts(from_ms(last_end))},
        "late_event_windows": [format_ts(from_ms(w)) for w in late_windows],
        "config": config,
    }
    advance = [r for r in records if r["case"] == "advance"]
    if advance:
        advance_ms = to_ms(parse_ts(min(r["event_time"] for r in advance)))
        summary["advance"] = {
            "transaction_ids": [r["transaction_id"] for r in advance],
            "event_time": format_ts(from_ms(advance_ms)),
            "window_start": format_ts(from_ms(window_bounds_ms(advance_ms, cfg.window_seconds)[0])),
            # Watermark minimo esperado cuando ambos shards recibieron su avance.
            "expected_watermark_at_least": format_ts(from_ms(advance_ms - cfg.watermark_seconds * 1000 - 1)),
        }
    return summary


# ============================================================
# 4. AISLAMIENTO DEL LABORATORIO (SOLO PUBLISH)
# ============================================================

def local_endpoint(port):
    if not 1024 <= port <= 65535:
        raise ValueError("Puerto LocalStack fuera de rango")
    return f"http://127.0.0.1:{port}"


def check_project(project):
    if not PROJECT_PATTERN.match(project or ""):
        raise ValueError("Nombre de proyecto invalido")
    if project in PROTECTED_PROJECTS:
        raise ValueError(f"Laboratorio historico protegido: {project}")


def isolate_environment(env, endpoint, region):
    """Rechaza configuraciones AWS heredadas ambiguas y aisla el proceso.

    Modifica el diccionario recibido (os.environ en ejecucion real).
    """
    present = [name for name in FORBIDDEN_AWS_VARS if env.get(name)]
    if present:
        raise ValueError("Configuracion AWS heredada no permitida: " + ", ".join(present))
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        if env.get(name) and env[name] != "test":
            raise ValueError(f"{name} distinta de la credencial ficticia")
    for name in ("AWS_REGION", "AWS_DEFAULT_REGION"):
        if env.get(name) and env[name] != region:
            raise ValueError(f"{name} distinta de la region solicitada")
    for name in [n for n in env if n.startswith("AWS_ENDPOINT_URL")]:
        if env[name] and env[name].rstrip("/") != endpoint:
            raise ValueError(f"{name} apunta a un endpoint distinto del laboratorio")
    for name in PROXY_VARS:
        env.pop(name, None)
    env["NO_PROXY"] = "127.0.0.1,localhost"
    env["AWS_CONFIG_FILE"] = os.devnull
    env["AWS_SHARED_CREDENTIALS_FILE"] = os.devnull
    env["AWS_EC2_METADATA_DISABLED"] = "true"
    env["AWS_USE_FIPS_ENDPOINT"] = "false"
    env["AWS_USE_DUALSTACK_ENDPOINT"] = "false"


def check_localstack_container(project, port, run=subprocess.run):
    """Exactamente un LocalStack del proyecto, saludable y publicado en 127.0.0.1:<puerto>."""
    listing = run(
        ["docker", "ps", "--filter", f"label=com.docker.compose.project={project}",
         "--filter", "label=com.docker.compose.service=localstack", "--format", "{{.ID}}"],
        capture_output=True, text=True, check=True,
    ).stdout.split()
    if len(listing) != 1:
        raise ValueError(f"Se esperaba 1 contenedor LocalStack del proyecto y hay {len(listing)}")
    info = json.loads(run(["docker", "inspect", listing[0]], capture_output=True, text=True,
                          check=True).stdout)[0]
    if info["State"].get("Status") != "running" or info["State"].get("Health", {}).get("Status") != "healthy":
        raise ValueError("LocalStack del proyecto no esta en ejecucion y saludable")
    bindings = (info["NetworkSettings"].get("Ports") or {}).get("4566/tcp") or []
    if not any(b.get("HostIp") == "127.0.0.1" and b.get("HostPort") == str(port) for b in bindings):
        raise ValueError("El puerto indicado no corresponde al LocalStack del proyecto")


# ============================================================
# 5. PUBLICACION (SIN REINTENTOS AUTOMATICOS)
# ============================================================

def select_phase(records, phase, expect_fingerprint):
    """Registros de la fase pedida. Una fase parcial exige la huella del lote
    completo, para publicar todas las fases sobre el mismo lote regenerado."""
    if phase == "all":
        return records
    if phase not in PHASES:
        raise ValueError(f"Fase desconocida: {phase}")
    fingerprint = batch_fingerprint(records)
    if not expect_fingerprint:
        raise ValueError("--phase parcial requiere --expect-fingerprint (huella del lote en modo generate)")
    if expect_fingerprint != fingerprint:
        raise ValueError("La huella no coincide: los parametros no regeneran el mismo lote")
    selected = [r for r in records if r["phase"] == phase]
    if not selected:
        raise ValueError(f"La fase {phase} no tiene registros en este lote")
    return selected


def publish(records, args):
    endpoint = local_endpoint(args.localstack_port)
    check_project(args.project)
    if not args.confirm_publish:
        raise ValueError("publish requiere --confirm-publish")
    fingerprint = batch_fingerprint(records)
    records = select_phase(records, args.phase, args.expect_fingerprint)
    if any(r["case"] == "invalid" for r in records) and not args.allow_invalid:
        raise ValueError("El lote contiene invalidos: publicar solo con --allow-invalid "
                         "cuando Flink y el consumidor los manejen")
    if args.send_interval_ms < 0:
        raise ValueError("--send-interval-ms no puede ser negativo")
    if not args.publish_log:
        raise ValueError("publish requiere --publish-log (archivo nuevo)")
    isolate_environment(os.environ, endpoint, args.region)
    check_localstack_container(args.project, args.localstack_port)

    import boto3
    from botocore.config import Config

    session = boto3.Session(aws_access_key_id="test", aws_secret_access_key="test",
                            region_name=args.region)
    config = Config(connect_timeout=5, read_timeout=15,
                    retries={"total_max_attempts": 1, "mode": "standard"})
    account = session.client("sts", endpoint_url=endpoint, config=config).get_caller_identity()["Account"]
    if account != LOCAL_ACCOUNT:
        raise ValueError("Cuenta STS distinta de la cuenta local de LocalStack")
    kinesis = session.client("kinesis", endpoint_url=endpoint, config=config)
    summary = kinesis.describe_stream_summary(StreamName=args.stream)["StreamDescriptionSummary"]
    arn = summary["StreamARN"]
    if summary["StreamStatus"] != "ACTIVE" or f":{args.region}:{LOCAL_ACCOUNT}:" not in arn:
        raise ValueError("Stream inactivo o fuera de la cuenta y region locales")

    sent = 0
    with open(args.publish_log, "x", encoding="utf-8") as log:
        log.write(json.dumps({"stream_arn": arn, "project": args.project, "endpoint": endpoint,
                              "phase": args.phase, "batch_fingerprint": fingerprint,
                              "records": len(records), "utc": format_ts(datetime.now(timezone.utc))}) + "\n")
        log.flush()
        for r in records:
            try:
                response = kinesis.put_record(StreamName=args.stream, Data=r["data"].encode("utf-8"),
                                              PartitionKey=r["partition_key"])
            except Exception as exc:
                log.write(json.dumps({"seq": r["seq"], "error": type(exc).__name__}) + "\n")
                log.flush()
                raise RuntimeError(f"Publicacion detenida en seq {r['seq']} tras {sent} registros; "
                                   "no se reintenta. Revisar el registro antes de reenviar.") from exc
            log.write(json.dumps({"seq": r["seq"], "case": r["case"], "phase": r["phase"],
                                  "transaction_id": r["transaction_id"], "shard": response["ShardId"],
                                  "sequence": response["SequenceNumber"]}) + "\n")
            log.flush()
            sent += 1
            if args.send_interval_ms and sent < len(records):
                time.sleep(args.send_interval_ms / 1000)
    return sent


# ============================================================
# 6. LINEA DE COMANDOS
# ============================================================

def build_parser():
    p = argparse.ArgumentParser(description="Productor consolidado del Capstone")
    p.add_argument("mode", choices=("generate", "publish"))
    p.add_argument("--count", type=int, default=20)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--base-time", help="Inicio del lote en UTC (ISO 8601). Por defecto, minuto actual.")
    p.add_argument("--interval-ms", type=int, default=1000, help="Separacion entre tiempos de evento")
    p.add_argument("--send-interval-ms", type=int, default=0, help="Pausa entre envios (publish)")
    p.add_argument("--refund-ratio", type=float, default=0.3)
    p.add_argument("--duplicates", type=int, default=0)
    p.add_argument("--out-of-order", type=int, default=0)
    p.add_argument("--late", type=int, default=0)
    p.add_argument("--invalid", type=int, default=0)
    p.add_argument("--window-seconds", type=int, default=60)
    p.add_argument("--watermark-seconds", type=int, default=10)
    p.add_argument("--late-margin-seconds", type=int, default=5)
    p.add_argument("--partition-key", choices=("transaction_id", "user_id", "fixed"), default="transaction_id")
    p.add_argument("--fixed-partition-key", default="capstone-fixed")
    p.add_argument("--close-window", action="store_true",
                   help="Agregar eventos de avance temporal en ambos shards (fase advance)")
    p.add_argument("--advance-per-shard", type=int, default=1)
    p.add_argument("--phase", choices=("all",) + PHASES, default="all",
                   help="Fase a publicar (publish); una fase parcial exige --expect-fingerprint")
    p.add_argument("--expect-fingerprint", help="Huella del lote informada por generate")
    p.add_argument("--output", help="Archivo JSONL nuevo con los registros generados")
    p.add_argument("--project", help="Proyecto Compose del laboratorio (publish)")
    p.add_argument("--localstack-port", type=int, help="Puerto LocalStack publicado (publish)")
    p.add_argument("--stream", default=STREAM_DEFAULT)
    p.add_argument("--region", default=REGION_DEFAULT)
    p.add_argument("--confirm-publish", action="store_true")
    p.add_argument("--allow-invalid", action="store_true")
    p.add_argument("--publish-log", help="Archivo nuevo con el resultado de cada envio (publish)")
    return p


def config_from_args(args):
    if args.base_time:
        base = datetime.fromisoformat(args.base_time)
    else:
        base = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    if base.tzinfo is None:
        raise ValueError("--base-time debe incluir zona horaria UTC")
    return GenerationConfig(
        count=args.count, seed=args.seed, base_time=base.astimezone(timezone.utc),
        interval_ms=args.interval_ms, refund_ratio=args.refund_ratio,
        duplicates=args.duplicates, out_of_order=args.out_of_order, late=args.late,
        invalid=args.invalid, window_seconds=args.window_seconds,
        watermark_seconds=args.watermark_seconds, late_margin_seconds=args.late_margin_seconds,
        partition_key=args.partition_key, fixed_partition_key=args.fixed_partition_key,
        close_window=args.close_window, advance_per_shard=args.advance_per_shard,
    )


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        cfg = config_from_args(args)
        records = generate_batch(cfg)
        problems = validate_batch(records, cfg)
        if problems:
            raise ValueError("Lote inconsistente: " + "; ".join(problems[:5]))
        summary = summarize(records, cfg)
        if args.output:
            with open(args.output, "x", encoding="utf-8") as out:
                for r in records:
                    out.write(json.dumps(r, ensure_ascii=False) + "\n")
        print(json.dumps(summary, indent=2, ensure_ascii=False))
        if args.mode == "generate":
            print("MODO GENERATE: lote valido; eventos publicados: 0")
            return 0
        if args.project is None or args.localstack_port is None:
            raise ValueError("publish requiere --project y --localstack-port")
        sent = publish(records, args)
        print(f"MODO PUBLISH: eventos publicados: {sent}")
        return 0
    except (ValueError, RuntimeError, FileExistsError) as exc:
        print(f"[BLOQUEO] {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
