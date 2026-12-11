# ============================================================
# CAPSTONE - DATA ENGINEERING
# RESULTADOS ESPERADOS INDEPENDIENTES (expected.txt)
# ============================================================
#
# Calcula, a partir de los manifiestos publicados, los grupos esperados por
# ventana UTC y tipo de evento: filas PostgreSQL, agregados Flink/Iceberg y
# tardios. Es deliberadamente INDEPENDIENTE de lo que se valida: no importa el
# productor (producer/), ni el procesamiento Flink, ni la conciliacion
# (app/reconcile_batch.py). Solo lee el JSON de cada manifiesto.
#
# Reglas (las del contrato de la prueba, no las del codigo validado):
# - Los registros "invalid:*" no llegan a PostgreSQL ni a los agregados.
# - Deduplicacion por transaction_id: cuenta la primera aparicion en el orden
#   de los manifiestos (pasarlos en orden de publicacion).
# - Ventana = minuto UTC del campo timestamp del evento.
# - case == "late": va a tardios (late_events); el resto, a los agregados.
#
# La salida tiene el formato que app/reconcile_batch.py acepta en
# --expected-txt (las lineas de promedio son informativas y no se parsean).
# Declarar solo ventanas cerradas (--windows): las ventanas abiertas, como las
# de los eventos de avance temporal, se excluyen.
#
# Uso:
#   python -I -B scripts/independent_expected.py --windows 12:00,12:01 \
#     --manifest <lote>/manifest.jsonl [--manifest ...] [--output <lote>/expected.txt]

import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

CENTS = Decimal("0.01")
HEADER = "ventana tipo      PG n   PG importe Flink n Flink importe late n late importe ok"


def read_manifest(path):
    with open(path, encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


def expected_groups(manifests):
    """{(HH:MM, tipo): [pg_n, pg_amount, metrics_n, metrics_amount, late_n, late_amount]}."""
    seen, groups = set(), {}
    for records in manifests:
        for record in records:
            if record["case"].startswith("invalid"):
                continue
            event = json.loads(record["data"])
            if event["transaction_id"] in seen:
                continue
            seen.add(event["transaction_id"])
            moment = datetime.fromisoformat(event["timestamp"])
            if moment.tzinfo is None:
                raise ValueError(f"Timestamp sin zona en un registro valido: {event['transaction_id']}")
            key = (moment.astimezone(timezone.utc).strftime("%H:%M"), event["event_type"])
            group = groups.setdefault(key, [0, Decimal("0"), 0, Decimal("0"), 0, Decimal("0")])
            amount = Decimal(str(event["amount"])).quantize(CENTS)
            group[0] += 1
            group[1] += amount
            if record["case"] == "late":
                group[4] += 1
                group[5] += amount
            else:
                group[2] += 1
                group[3] += amount
    return groups


def render(groups, windows, sources):
    lines = ["calculo independiente desde " + ", ".join(sources), HEADER]
    for (window, etype), g in sorted(groups.items()):
        if window not in windows:
            continue
        ok = g[0] == g[2] + g[4] and g[1] == g[3] + g[5]
        lines.append(f"{window}   {etype:<9} {g[0]:>4} {g[1]:>12.2f} {g[2]:>7} {g[3]:>13.2f} "
                     f"{g[4]:>6} {g[5]:>12.2f} {ok}")
        average = (g[1] / g[0]).quantize(CENTS, rounding=ROUND_HALF_UP)
        lines.append(f"  promedio esperado {window} {etype} (HALF_UP, informativo): {average}")
    return "\n".join(lines) + "\n"


def parse_windows(text):
    windows = {w.strip() for w in text.split(",") if w.strip()}
    for window in windows:
        datetime.strptime(window, "%H:%M")
    if not windows:
        raise ValueError("--windows no puede estar vacio")
    return windows


def main(argv=None):
    parser = argparse.ArgumentParser(description="expected.txt independiente desde manifiestos")
    parser.add_argument("--manifest", action="append", required=True,
                        help="manifest.jsonl (repetible, en orden de publicacion)")
    parser.add_argument("--windows", required=True, help="Ventanas cerradas a declarar, HH:MM separadas por coma")
    parser.add_argument("--output", help="Archivo nuevo (no se sobrescribe); por defecto, salida estandar")
    args = parser.parse_args(argv)
    try:
        windows = parse_windows(args.windows)
        manifests = [read_manifest(p) for p in args.manifest]
        sources = [f"{Path(p).parent.name}/{Path(p).name} sha256 "
                   f"{hashlib.sha256(Path(p).read_bytes()).hexdigest()[:16]}" for p in args.manifest]
        groups = expected_groups(manifests)
        missing = sorted(w for w in windows if not any(k[0] == w for k in groups))
        if missing:
            raise ValueError("Ventanas sin eventos en los manifiestos: " + ", ".join(missing))
        text = render(groups, windows, sources)
        if args.output:
            with open(args.output, "x", encoding="utf-8") as handle:
                handle.write(text)
        print(text, end="")
        return 0
    except (ValueError, KeyError, FileExistsError, json.JSONDecodeError) as exc:
        print(f"[BLOQUEO] {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
