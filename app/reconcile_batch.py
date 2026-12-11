# ============================================================
# CAPSTONE - CONCILIACION HIBRIDA REPRODUCIBLE (DuckDB)
# ============================================================
# Compara, por ventana tumbling de event time y tipo de evento:
#   PostgreSQL (analytics.mv_transactions, rol duckdb_app, READ_ONLY)
#   = Iceberg transaction_metrics + Iceberg late_events
# y, si se informa el manifiesto del lote, contra los resultados
# esperados derivados de ese manifiesto (y de expected.txt).
#
# Seguridad:
# - Solo endpoints loopback (127.0.0.1, localhost, ::1) con puerto
#   explicito; nunca un endpoint AWS. Credenciales S3 ficticias
#   explicitas (test/test) con alcance s3://lakehouse/.
# - Contrasena de duckdb_app solo desde la variable DUCKDB_DB_PASSWORD
#   (o .env); nunca por argumento ni en la salida o en los errores.
# - PostgreSQL adjunto en modo READ_ONLY y sesion con
#   default_transaction_read_only. Iceberg solo se lee. Las tablas de
#   trabajo rc_* son temporales y en memoria de DuckDB.
# - Extensiones solo con LOAD (sin descargas): postgres, httpfs, iceberg.
#
# Salida: 0 = OK; 1 = MISMATCH o control del lote fallido;
#         2 = error de configuracion, conexion o lectura inestable;
#         3 = SPLIT: ramas coincidentes, pero algun grupo tiene varias filas
#             en transaction_metrics (agregado parcial; ver reconcile_batch.sql).
#
# Uso (PowerShell, laboratorio gen4):
#   .venv\Scripts\python.exe -B app\reconcile_batch.py `
#     --pg-port 5436 --s3-endpoint http://127.0.0.1:4571 `
#     --window-from 2026-12-09T11:59:00Z --window-to 2026-12-09T12:02:00Z `
#     --manifest <lote>\manifest.jsonl --expected-txt <lote>\expected.txt `
#     --output <carpeta de evidencias>\reconcile.json

import argparse
import hashlib
import ipaddress
import json
import os
import re
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SQL_FILE = PROJECT_ROOT / "sql" / "validation" / "reconcile_batch.sql"
TOOL_VERSION = "1"
ALLOWED_DB_USERS = ("duckdb_app",)
LOOPBACK_NAMES = ("localhost",)
CENTS = Decimal("0.01")
EXIT_OK, EXIT_MISMATCH, EXIT_ERROR, EXIT_SPLIT = 0, 1, 2, 3
EXIT_CODES = {"OK": EXIT_OK, "MISMATCH": EXIT_MISMATCH, "UNSTABLE": EXIT_ERROR, "SPLIT": EXIT_SPLIT}
ICEBERG_TABLES = ("transaction_metrics", "late_events")
ICEBERG_LOCATION = re.compile(
    r"^s3://lakehouse/warehouse/lakehouse_db/(?P<table>[a-z_]+)/metadata/"
    r"[0-9]{5}-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.metadata\.json$"
)


class ConfigError(Exception):
    """Configuracion o entorno no valido (salida 2)."""


# ============================================================
# 1. VALIDACIONES DE ENTORNO LOCAL
# ============================================================

def is_loopback_host(host):
    if not host:
        return False
    if host.lower() in LOOPBACK_NAMES:
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def validate_s3_endpoint(url):
    """Devuelve 'host:puerto' para DuckDB; rechaza cualquier endpoint no local."""
    parts = urlsplit(url or "")
    if parts.scheme != "http":
        raise ConfigError("El endpoint S3 debe usar http:// hacia LocalStack local")
    if parts.username or parts.password or parts.query or parts.fragment:
        raise ConfigError("El endpoint S3 no puede incluir credenciales, query ni fragmento")
    if parts.path not in ("", "/"):
        raise ConfigError("El endpoint S3 no puede incluir una ruta")
    if not is_loopback_host(parts.hostname):
        raise ConfigError("El endpoint S3 debe ser loopback (127.0.0.1, localhost o ::1)")
    if parts.port is None:
        raise ConfigError("El endpoint S3 debe indicar un puerto explicito")
    host = f"[{parts.hostname}]" if ":" in parts.hostname else parts.hostname
    return f"{host}:{parts.port}"


def validate_pg(host, port, user):
    if not is_loopback_host(host):
        raise ConfigError("PostgreSQL debe ser loopback (127.0.0.1, localhost o ::1)")
    if not 1 <= int(port) <= 65535:
        raise ConfigError("Puerto PostgreSQL fuera de rango")
    if user not in ALLOWED_DB_USERS:
        raise ConfigError(f"Usuario PostgreSQL no autorizado; usar {', '.join(ALLOWED_DB_USERS)}")


def parse_utc(value, window_seconds):
    """ISO 8601 con zona obligatoria -> datetime UTC sin zona, alineado a la ventana."""
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise ConfigError(f"Fecha no valida: {value}") from None
    if moment.tzinfo is None:
        raise ConfigError(f"La fecha debe indicar zona horaria: {value}")
    moment = moment.astimezone(timezone.utc).replace(tzinfo=None)
    epoch = moment - datetime(1970, 1, 1)
    if epoch.microseconds or int(epoch.total_seconds()) % window_seconds:
        raise ConfigError(f"La fecha debe coincidir con un inicio de ventana de {window_seconds} s: {value}")
    return moment


def window_of(moment_utc, window_seconds):
    """Ventana tumbling alineada al epoch (misma semantica que Flink)."""
    epoch = datetime(1970, 1, 1)
    seconds = int((moment_utc - epoch).total_seconds() // window_seconds) * window_seconds
    return epoch + timedelta(seconds=seconds)


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


# ============================================================
# 2. RESULTADOS ESPERADOS DESDE EL MANIFIESTO
# ============================================================
# El manifiesto conserva el caso con el que se genero cada registro.
# valid/out_of_order: PostgreSQL y agregados Flink.
# late: PostgreSQL y late_events (su ventana ya estaba cerrada).
# duplicate: copia exacta de una transaccion ya contada, en el mismo
#   manifiesto o en uno anterior (no suma).
# invalid:*: rechazado por ambas ramas (no suma).
# advance: evento valido de avance temporal. Si su ventana cae fuera del
#   universo (la ultima, todavia abierta), se excluye por transaction_id;
#   si cae dentro (un lote posterior la cerro), se agrega como valido.
# Varios manifiestos (en orden de publicacion) dan el esperado acumulado.

def expected_from_manifests(paths, window_seconds, window_from, window_to):
    groups = defaultdict(lambda: {"pg": [0, Decimal("0")], "metrics": [0, Decimal("0")],
                                  "late": [0, Decimal("0")]})
    seen = {}
    excluded = []
    cases = defaultdict(int)
    records = []
    for path in paths:
        with open(path, encoding="utf-8") as handle:
            records += [json.loads(line) for line in handle if line.strip()]
    for record in records:
        case = record["case"]
        cases[case] += 1
        if case.startswith("invalid"):
            continue
        if case not in ("valid", "out_of_order", "late", "duplicate", "advance"):
            raise ConfigError(f"Caso de manifiesto desconocido: {case}")
        payload = json.loads(record["data"], parse_float=Decimal)
        tid = payload["transaction_id"]
        if case == "duplicate":
            if seen.get(tid) != record["data"]:
                raise ConfigError(f"Duplicado sin original identico en el manifiesto: {tid}")
            continue
        if tid in seen:
            raise ConfigError(f"transaction_id repetido sin marcar como duplicado: {tid}")
        seen[tid] = record["data"]
        moment = datetime.fromisoformat(payload["timestamp"]).astimezone(timezone.utc).replace(tzinfo=None)
        window = window_of(moment, window_seconds)
        if case == "advance" and not window_from <= window < window_to:
            excluded.append(tid)
            continue
        key = (window, payload["event_type"])
        amount = Decimal(payload["amount"]).quantize(CENTS)
        targets = ("pg", "late") if case == "late" else ("pg", "metrics")
        for target in targets:
            groups[key][target][0] += 1
            groups[key][target][1] += amount
    rows = [(w, t, g["pg"][0], g["pg"][1], g["metrics"][0], g["metrics"][1], g["late"][0], g["late"][1])
            for (w, t), g in sorted(groups.items())]
    # postgres_rows: transacciones validas unicas de todos los manifiestos
    # (incluidos los avances): filas que debe mostrar la vista materializada.
    return rows, excluded, {"records": len(records), "postgres_rows": len(seen),
                            "cases": dict(sorted(cases.items()))}


EXPECTED_TXT_ROW = re.compile(
    r"^(\d{2}:\d{2})\s+([A-Z_]+)\s+(\d+)\s+([\d.]+)\s+(\d+)\s+([\d.]+)\s+(\d+)\s+([\d.]+)\s+(True|False)\s*$")


def parse_expected_txt(*paths):
    """Une uno o mas expected.txt (uno por lote); un grupo repetido es un error."""
    rows = {}
    for path in paths:
        found = 0
        with open(path, encoding="utf-8-sig") as handle:
            for line in handle:
                match = EXPECTED_TXT_ROW.match(line.strip())
                if match:
                    hhmm, etype, pg_n, pg_a, m_n, m_a, l_n, l_a, _ = match.groups()
                    if (hhmm, etype) in rows:
                        raise ConfigError(f"Grupo {hhmm} {etype} repetido entre archivos expected.txt")
                    rows[(hhmm, etype)] = (int(pg_n), Decimal(pg_a).quantize(CENTS), int(m_n),
                                           Decimal(m_a).quantize(CENTS), int(l_n), Decimal(l_a).quantize(CENTS))
                    found += 1
        if not found:
            raise ConfigError("expected.txt no contiene filas de ventana reconocibles")
    return rows


def evaluate_freshness(last_refresh, mv, expected_rows=None):
    """Ultimo refresco OK frente a la vista visible (y al total esperado, si se conoce).

    La vista refleja el ultimo refresco: si el refresco informa otras filas u otro
    max(arrival_timestamp) que los visibles, o la vista no tiene las filas que
    exigen los manifiestos, la rama PostgreSQL no corresponde a los datos esperados.
    """
    problems = []
    if last_refresh is None:
        problems.append("sin refresco OK registrado")
    else:
        if last_refresh["row_count"] != mv["rows"]:
            problems.append("filas del ultimo refresco distintas de las visibles")
        if last_refresh["max_arrival_utc"] != mv["max_arrival_utc"]:
            problems.append("max(arrival_timestamp) del refresco distinto del visible")
    if expected_rows is not None and mv["rows"] != expected_rows:
        problems.append(f"la vista tiene {mv['rows']} filas y los manifiestos exigen {expected_rows}")
    return {"last_refresh": last_refresh, "mv": mv, "expected_rows": expected_rows,
            "ok": not problems, "problems": problems}


def crosscheck_expected_txt(expected_rows, txt_rows, window_from, window_to):
    """expected.txt (HH:MM) debe coincidir con lo derivado del manifiesto en el universo."""
    if window_to - window_from > timedelta(days=1):
        raise ConfigError("La comparacion con expected.txt requiere un universo menor a 24 h")
    labels, moment = set(), window_from
    while moment < window_to:  # etiquetas HH:MM de todas las ventanas del universo
        labels.add(moment.strftime("%H:%M"))
        moment += timedelta(minutes=1)
    derived = {(w.strftime("%H:%M"), t): tuple(v) for (w, t, *v) in expected_rows
               if window_from <= w < window_to}
    txt = {k: v for k, v in txt_rows.items() if k[0] in labels}
    return derived == txt, derived, txt


# ============================================================
# 3. TABLAS DE TRABAJO Y CONCILIACION (sin red; usado por las pruebas)
# ============================================================

def create_work_tables(con):
    con.execute("""
        CREATE TEMP TABLE rc_pg (transaction_id VARCHAR, event_type VARCHAR,
                                 amount DECIMAL(18, 2), event_time TIMESTAMPTZ);
        CREATE TEMP TABLE rc_metrics (window_start TIMESTAMP, window_end TIMESTAMP, event_type VARCHAR,
                                      transaction_count BIGINT, total_amount DOUBLE, average_amount DOUBLE);
        CREATE TEMP TABLE rc_late (transaction_id VARCHAR, event_type VARCHAR, amount DOUBLE,
                                   event_time TIMESTAMP);
        CREATE TEMP TABLE rc_expected (window_start TIMESTAMP, event_type VARCHAR,
                                       exp_pg_count BIGINT, exp_pg_amount DECIMAL(18, 2),
                                       exp_metrics_count BIGINT, exp_metrics_amount DECIMAL(18, 2),
                                       exp_late_count BIGINT, exp_late_amount DECIMAL(18, 2));
        CREATE TEMP TABLE rc_excluded (transaction_id VARCHAR);
    """)


def load_expected(con, expected_rows, excluded_ids):
    if expected_rows:
        con.executemany("INSERT INTO rc_expected VALUES (?, ?, ?, ?, ?, ?, ?, ?)", expected_rows)
    if excluded_ids:
        con.executemany("INSERT INTO rc_excluded VALUES (?)", [(tid,) for tid in excluded_ids])


def reconcile(con, window_from, window_to, window_seconds, has_expected):
    result = con.execute(SQL_FILE.read_text(encoding="utf-8"), {
        "window_from": window_from, "window_to": window_to,
        "window_seconds": window_seconds, "has_expected": has_expected})
    columns = [column[0] for column in result.description]
    return [dict(zip(columns, row)) for row in result.fetchall()]


def check_excluded(con, window_from, window_to, window_seconds):
    """Cada transaction_id excluido debe estar una vez en PostgreSQL, fuera del universo."""
    rows = con.execute("""
        SELECT x.transaction_id,
               (SELECT count(*) FROM rc_pg p WHERE p.transaction_id = x.transaction_id) AS in_pg,
               (SELECT min(timezone('UTC', p.event_time)) FROM rc_pg p
                 WHERE p.transaction_id = x.transaction_id) AS event_time_utc,
               (SELECT count(*) FROM rc_late l WHERE l.transaction_id = x.transaction_id) AS in_late
        FROM rc_excluded x ORDER BY 1
    """).fetchall()
    checks = []
    for tid, in_pg, moment, in_late in rows:
        window = window_of(moment, window_seconds) if moment else None
        outside = window is not None and not (window_from <= window < window_to)
        checks.append({"transaction_id": tid, "postgres_rows": in_pg, "late_rows": in_late,
                       "window_start_utc": window.strftime("%Y-%m-%dT%H:%M:%SZ") if window else None,
                       "outside_universe": outside, "ok": in_pg == 1 and in_late == 0 and outside})
    return checks


def overall_status(rows, lot_ok, stable):
    """Estado global: UNSTABLE > MISMATCH > SPLIT > OK.

    SPLIT nunca se informa como OK: los totales coinciden, pero algun grupo
    llego partido en varias filas de transaction_metrics.
    """
    if not stable:
        return "UNSTABLE"
    if not rows or not lot_ok or any(r["status"] == "MISMATCH" for r in rows):
        return "MISMATCH"
    if any(r["status"] == "SPLIT" for r in rows):
        return "SPLIT"
    return "OK"


def summarize(rows):
    total = {"pg_count": 0, "pg_amount": Decimal("0.00"), "metrics_count": 0,
             "metrics_amount": Decimal("0.00"), "late_count": 0, "late_amount": Decimal("0.00")}
    for row in rows:
        for key in total:
            total[key] += row[key]
    total["diff_count"] = total["pg_count"] - total["metrics_count"] - total["late_count"]
    total["diff_amount"] = total["pg_amount"] - total["metrics_amount"] - total["late_amount"]
    return total


# ============================================================
# 4. LECTURA DEL LABORATORIO (PostgreSQL READ_ONLY + Iceberg)
# ============================================================

def connect_lab(args, s3_endpoint):
    import duckdb
    from psycopg.conninfo import make_conninfo

    password = os.environ.get("DUCKDB_DB_PASSWORD")
    if not password:
        raise ConfigError("Falta DUCKDB_DB_PASSWORD (variable de entorno o .env)")
    con = duckdb.connect(":memory:")
    con.execute("SET autoinstall_known_extensions = false")
    con.execute("SET autoload_known_extensions = false")
    for extension in ("postgres", "httpfs", "iceberg"):
        try:
            con.execute(f"LOAD {extension}")
        except Exception:
            raise ConfigError(f"Extension DuckDB '{extension}' no instalada en este entorno") from None
    con.execute("SET TimeZone = 'UTC'")
    # Credenciales S3 ficticias y explicitas, solo para el bucket local.
    con.execute(f"""
        CREATE SECRET capstone_localstack (
            TYPE S3, KEY_ID 'test', SECRET 'test', REGION 'us-east-1',
            ENDPOINT '{s3_endpoint}', URL_STYLE 'path', USE_SSL false,
            SCOPE 's3://lakehouse/')
    """)
    conninfo = make_conninfo(host=args.pg_host, port=args.pg_port, dbname=args.pg_db, user=args.pg_user,
                             password=password, connect_timeout=5, application_name="capstone_reconcile",
                             options="-c default_transaction_read_only=on")
    try:
        con.execute(f"ATTACH '{conninfo.replace(chr(39), chr(39) * 2)}' AS pg (TYPE postgres, READ_ONLY)")
    except Exception:
        # No propagar el mensaje: podria contener la cadena de conexion.
        raise ConfigError("No se pudo conectar DuckDB con PostgreSQL (revisar puerto, rol y contrasena)") from None
    return con


def catalog_locations(con):
    rows = con.execute("""
        SELECT table_name, metadata_location
        FROM postgres_query('pg',
            'SELECT table_name, metadata_location FROM public.iceberg_tables
              WHERE catalog_name = ''jdbc_catalog'' AND table_namespace = ''lakehouse_db''')
    """).fetchall()
    found = {name: location for name, location in rows}
    locations = {}
    for table in ICEBERG_TABLES:
        location = found.get(table)
        match = ICEBERG_LOCATION.match(location or "")
        if not match or match.group("table") != table:
            raise ConfigError(f"Metadata Iceberg ausente o fuera del warehouse local: {table}")
        locations[table] = location
    return locations


def snapshot_info(con, location):
    row = con.execute(f"""
        SELECT snapshot_id, sequence_number, timestamp_ms, operation,
               map_extract_value(summary, 'total-records') AS total_records,
               map_extract_value(summary, 'flink.max-committed-checkpoint-id') AS checkpoint_id
        FROM iceberg_snapshots('{location}')
        ORDER BY sequence_number DESC LIMIT 1
    """).fetchone()
    if row is None:
        return {"metadata_file": location.rsplit("/", 1)[-1], "snapshot_id": None, "total_records": "0"}
    return {"metadata_file": location.rsplit("/", 1)[-1], "snapshot_id": str(row[0]), "sequence_number": row[1],
            "committed_utc": row[2].strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z", "operation": row[3],
            "total_records": row[4], "flink_checkpoint_id": row[5]}


def mv_state(con):
    count, max_arrival = con.execute("""
        SELECT n, max_arrival FROM postgres_query('pg',
            'SELECT count(*) AS n, max(arrival_timestamp) AS max_arrival FROM analytics.mv_transactions')
    """).fetchone()
    return {"rows": count, "max_arrival_utc": max_arrival.astimezone(timezone.utc).isoformat() if max_arrival else None}


def last_refresh(con):
    """Ultimo refresco OK de la vista (requiere la migracion 002 para duckdb_reader)."""
    try:
        row = con.execute("""
            SELECT refresh_id, finished_at, row_count, max_arrival_timestamp
            FROM postgres_query('pg',
                'SELECT refresh_id, finished_at, row_count, max_arrival_timestamp
                   FROM analytics.mv_refresh_log
                  WHERE status = ''OK'' AND view_name = ''analytics.mv_transactions''
                  ORDER BY refresh_id DESC LIMIT 1')
        """).fetchone()
    except Exception:
        raise ConfigError("No se pudo leer analytics.mv_refresh_log: aplicar la migracion 002") from None
    if row is None:
        return None
    utc = lambda value: value.astimezone(timezone.utc).isoformat() if value else None  # noqa: E731
    return {"refresh_id": row[0], "finished_utc": utc(row[1]), "row_count": row[2], "max_arrival_utc": utc(row[3])}


def load_lab(con, locations):
    con.execute("""
        INSERT INTO rc_pg
        SELECT transaction_id, event_type, CAST(amount_txt AS DECIMAL(18, 2)), event_time
        FROM postgres_query('pg',
            'SELECT transaction_id::text AS transaction_id, event_type, amount::text AS amount_txt,
                    event_time FROM analytics.mv_transactions')
    """)
    # Importes con mas de 2 decimales se redondearian al convertir: se rechazan.
    extra = con.execute("""
        SELECT count(*) FROM postgres_query('pg',
            'SELECT 1 FROM analytics.mv_transactions WHERE amount <> round(amount, 2)')
    """).fetchone()[0]
    if extra:
        raise ConfigError(f"{extra} importes de PostgreSQL con mas de 2 decimales")
    con.execute(f"""
        INSERT INTO rc_metrics
        SELECT window_start, window_end, event_type, transaction_count, total_amount, average_amount
        FROM iceberg_scan('{locations["transaction_metrics"]}')
    """)
    con.execute(f"""
        INSERT INTO rc_late
        SELECT transaction_id, event_type, amount, event_time
        FROM iceberg_scan('{locations["late_events"]}')
    """)


# ============================================================
# 5. PRESENTACION
# ============================================================

def fmt(value):
    if value is None:
        return "-"
    if isinstance(value, bool):
        return "si" if value else "no"
    return str(value)


def print_rows(rows):
    header = ("ventana UTC", "tipo", "PG n", "PG importe", "Ice n", "Ice importe", "tard n", "tard importe",
              "dif n", "dif importe", "prom PG", "prom Ice+tard", "prom esp", "esperado", "presencia",
              "estado", "detalle")
    print(" | ".join(header))
    for r in rows:
        presence = "".join(flag for flag, on in (("P", r["in_pg"]), ("I", r["in_metrics"]),
                                                 ("T", r["in_late"]), ("E", r["in_expected"])) if on)
        print(" | ".join(fmt(v) for v in (r["window_start_utc"][11:16], r["event_type"], r["pg_count"],
                                          r["pg_amount"], r["metrics_count"], r["metrics_amount"],
                                          r["late_count"], r["late_amount"], r["diff_count"], r["diff_amount"],
                                          r["pg_avg"], r["combined_avg"], r["exp_avg"],
                                          r["expected_ok"], presence, r["status"], r["detail"] or "")))


def to_json(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(type(value).__name__)


# ============================================================
# 6. PROGRAMA PRINCIPAL
# ============================================================

def build_parser():
    parser = argparse.ArgumentParser(description="Conciliacion hibrida PostgreSQL vs Iceberg (+ tardios)")
    parser.add_argument("--pg-host", default="127.0.0.1")
    parser.add_argument("--pg-port", type=int, required=True, help="Puerto PostgreSQL publicado del laboratorio")
    parser.add_argument("--pg-db", default="lakehouse")
    parser.add_argument("--pg-user", default="duckdb_app")
    parser.add_argument("--s3-endpoint", required=True, help="Endpoint LocalStack, p. ej. http://127.0.0.1:4571")
    parser.add_argument("--window-from", required=True, help="Inicio inclusivo del universo (ISO 8601 con zona)")
    parser.add_argument("--window-to", required=True, help="Fin exclusivo del universo (ISO 8601 con zona)")
    parser.add_argument("--window-seconds", type=int, default=60)
    parser.add_argument("--manifest", action="append",
                        help="manifest.jsonl de un lote (repetible, en orden de publicacion): esperado acumulado")
    parser.add_argument("--expected-txt", action="append",
                        help="expected.txt independiente de un lote (repetible) para contrastar con los manifiestos")
    parser.add_argument("--output", help="Archivo JSON nuevo con la evidencia (no se sobrescribe)")
    return parser


def run(argv=None):
    args = build_parser().parse_args(argv)
    started = datetime.now(timezone.utc)
    s3_endpoint = validate_s3_endpoint(args.s3_endpoint)
    validate_pg(args.pg_host, args.pg_port, args.pg_user)
    if args.window_seconds <= 0:
        raise ConfigError("--window-seconds debe ser positivo")
    window_from = parse_utc(args.window_from, args.window_seconds)
    window_to = parse_utc(args.window_to, args.window_seconds)
    if window_from >= window_to:
        raise ConfigError("--window-from debe ser anterior a --window-to")
    if args.expected_txt and not args.manifest:
        raise ConfigError("--expected-txt requiere --manifest")
    if args.expected_txt and args.window_seconds % 60:
        raise ConfigError("--expected-txt usa etiquetas HH:MM: requiere ventanas multiplo de 60 s")
    if args.output and Path(args.output).exists():
        raise ConfigError("El archivo de salida ya existe; indicar uno nuevo")

    expected_rows, excluded, manifest_info = [], [], None
    lot_ok = True
    if args.manifest:
        expected_rows, excluded, manifest_info = expected_from_manifests(args.manifest, args.window_seconds,
                                                                         window_from, window_to)
        manifest_info["files"] = [{"path": Path(m).name, "sha256": sha256_file(m)} for m in args.manifest]
    if args.expected_txt:
        same, derived, txt = crosscheck_expected_txt(expected_rows, parse_expected_txt(*args.expected_txt),
                                                     window_from, window_to)
        manifest_info["expected_txt_sha256"] = [sha256_file(t) for t in args.expected_txt]
        manifest_info["expected_txt_matches_manifest"] = same
        lot_ok &= same

    try:
        from dotenv import load_dotenv
        load_dotenv(PROJECT_ROOT / ".env", override=False)
    except ImportError:
        pass

    con = connect_lab(args, s3_endpoint)
    import duckdb
    create_work_tables(con)
    load_expected(con, expected_rows, excluded)

    locations = catalog_locations(con)
    before = {table: snapshot_info(con, location) for table, location in locations.items()}
    mv_before = mv_state(con)
    freshness = evaluate_freshness(last_refresh(con), mv_before,
                                   manifest_info["postgres_rows"] if manifest_info else None)
    load_lab(con, locations)
    rows = reconcile(con, window_from, window_to, args.window_seconds, bool(args.manifest))
    excluded_checks = check_excluded(con, window_from, window_to, args.window_seconds)
    # Estabilidad: mismos registros en Iceberg y en la vista al terminar.
    after_locations = catalog_locations(con)
    after = {table: snapshot_info(con, location) for table, location in after_locations.items()}
    mv_after = mv_state(con)
    stable = (mv_before == mv_after
              and all(before[t]["total_records"] == after[t]["total_records"] for t in ICEBERG_TABLES))
    extensions = dict(con.execute(
        "SELECT extension_name, extension_version FROM duckdb_extensions() WHERE loaded "
        "AND extension_name IN ('postgres_scanner', 'httpfs', 'iceberg')").fetchall())
    con.close()

    totals = summarize(rows)
    mismatches = [r for r in rows if r["status"] == "MISMATCH"]
    splits = [r for r in rows if r["status"] == "SPLIT"]
    lot_ok &= all(check["ok"] for check in excluded_checks) and freshness["ok"]
    status = overall_status(rows, lot_ok, stable)

    print(f"DuckDB {duckdb.__version__} | extensiones {extensions}")
    print(f"PostgreSQL {args.pg_user}@{args.pg_host}:{args.pg_port}/{args.pg_db} (READ_ONLY) | S3 {s3_endpoint}")
    print(f"Universo UTC [{window_from:%Y-%m-%dT%H:%M:%SZ}, {window_to:%Y-%m-%dT%H:%M:%SZ}) "
          f"| ventana {args.window_seconds} s")
    for table, info in before.items():
        print(f"Iceberg {table}: {info['metadata_file']} snapshot {info['snapshot_id']} "
              f"registros {info['total_records']}")
    print(f"mv_transactions: {mv_before['rows']} filas, max arrival {mv_before['max_arrival_utc']}")
    refresh = freshness["last_refresh"] or {}
    print(f"Frescura: ultimo refresco OK {refresh.get('refresh_id')} fin {refresh.get('finished_utc')} filas "
          f"{refresh.get('row_count')} max arrival {refresh.get('max_arrival_utc')} -> "
          f"{'OK' if freshness['ok'] else 'FALLO: ' + '; '.join(freshness['problems'])}")
    if manifest_info:
        for item in manifest_info["files"]:
            print(f"Manifiesto {item['path']}: sha256 {item['sha256']}")
        print(f"Manifiestos: {manifest_info['records']} registros; filas PostgreSQL esperadas "
              f"{manifest_info['postgres_rows']}")
        if "expected_txt_matches_manifest" in manifest_info:
            print(f"expected.txt coincide con el manifiesto: {manifest_info['expected_txt_matches_manifest']}")
    for check in excluded_checks:
        print(f"Excluido {check['transaction_id']}: PG {check['postgres_rows']}, ventana "
              f"{check['window_start_utc']}, fuera del universo {check['outside_universe']} -> "
              f"{'OK' if check['ok'] else 'FALLO'}")
    print()
    print_rows(rows)
    print()
    print(f"Totales: PostgreSQL {totals['pg_count']} / {totals['pg_amount']} | Iceberg {totals['metrics_count']} / "
          f"{totals['metrics_amount']} | tardios {totals['late_count']} / {totals['late_amount']} | "
          f"diferencia {totals['diff_count']} / {totals['diff_amount']}")
    print(f"Lectura estable: {stable} | Grupos: {len(rows)} | MISMATCH: {len(mismatches)} | "
          f"SPLIT: {len(splits)} | Estado: {status}")

    if args.output:
        evidence = {
            "tool": "app/reconcile_batch.py", "tool_version": TOOL_VERSION,
            "started_utc": started.isoformat(), "finished_utc": datetime.now(timezone.utc).isoformat(),
            "duckdb_version": duckdb.__version__, "extensions": extensions,
            "postgres": {"host": args.pg_host, "port": args.pg_port, "db": args.pg_db, "user": args.pg_user,
                         "mode": "READ_ONLY", "source": "analytics.mv_transactions"},
            "s3_endpoint": s3_endpoint,
            "universe_utc": {"from_inclusive": window_from.isoformat() + "Z",
                             "to_exclusive": window_to.isoformat() + "Z",
                             "window_seconds": args.window_seconds},
            "iceberg_before": before, "iceberg_after": after,
            "mv_before": mv_before, "mv_after": mv_after, "stable_read": stable, "freshness": freshness,
            "manifest": manifest_info, "excluded_checks": excluded_checks,
            "rows": rows, "totals": totals, "status": status,
        }
        with open(args.output, "x", encoding="utf-8") as handle:
            json.dump(evidence, handle, ensure_ascii=False, indent=2, default=to_json)
        print(f"Evidencia JSON: {args.output}")

    return EXIT_CODES[status]


def main(argv=None):
    try:
        return run(argv)
    except ConfigError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return EXIT_ERROR
    except Exception as error:  # noqa: BLE001 - nunca mostrar la cadena de conexion
        secret = os.environ.get("DUCKDB_DB_PASSWORD")
        message = str(error)
        if secret:
            message = message.replace(secret, "***")
        print(f"ERROR: {type(error).__name__}: {message}", file=sys.stderr)
        return EXIT_ERROR


if __name__ == "__main__":
    sys.exit(main())
