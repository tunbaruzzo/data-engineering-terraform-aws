# ============================================================
# TESTS DE LA CONCILIACION HIBRIDA (app/reconcile_batch.py)
# ============================================================
# Sin red ni laboratorio: DuckDB en memoria con las tablas temporales
# rc_* que la herramienta carga desde PostgreSQL e Iceberg. Las
# inconsistencias se simulan en esas tablas; los datos de gen4 no se
# modifican. Se usa la misma consulta sql/validation/reconcile_batch.sql.
# Uso: .venv\Scripts\python.exe -B -m unittest tests.test_reconcile_batch -v

import io
import json
import os
import sys
import tempfile
import unittest
from collections import defaultdict
from contextlib import redirect_stderr
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from unittest import mock

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "app"))

import reconcile_batch as rb  # noqa: E402

W = 60
DAY = "2026-12-09"
FROM = datetime(2026, 12, 9, 11, 59)
TO = datetime(2026, 12, 9, 12, 2)

# Lote reducido con la estructura de lote-01:
# (caso, transaction_id, event time UTC, tipo, importe)
EVENTS = [
    ("valid", "a1", "12:00:05", "PURCHASE", "0.10"),
    ("valid", "a2", "12:00:15", "PURCHASE", "0.20"),
    ("out_of_order", "a3", "12:00:10", "PURCHASE", "1000.00"),
    ("valid", "a4", "12:00:40", "REFUND", "50.00"),
    ("duplicate", "a4", "12:00:40", "REFUND", "50.00"),
    ("valid", "a5", "12:01:20", "PURCHASE", "10.01"),
    ("valid", "a6", "12:01:50", "PURCHASE", "20.02"),
    ("advance", "adv-0", "12:02:15", "PURCHASE", "7.00"),
    ("advance", "adv-1", "12:02:15", "PURCHASE", "8.00"),
    ("late", "l1", "11:59:36", "PURCHASE", "100.10"),
    ("late", "l2", "11:59:41", "PURCHASE", "200.20"),
    ("invalid:negative_amount", "i1", "12:00:55", "PURCHASE", "-5.00"),
]


def payload(tid, hms, etype, amount):
    return json.dumps({"transaction_id": tid, "user_id": "user_0001", "event_type": etype,
                       "amount": float(amount), "currency": "ARS",
                       "timestamp": f"{DAY}T{hms}.000+00:00"}, separators=(",", ":"))


def write_manifest(directory, events=EVENTS):
    path = Path(directory) / "manifest.jsonl"
    with open(path, "w", encoding="utf-8") as handle:
        for seq, (case, tid, hms, etype, amount) in enumerate(events):
            handle.write(json.dumps({"seq": seq, "case": case, "transaction_id": tid,
                                     "data": payload(tid, hms, etype, amount)}) + "\n")
    return path


def ts(hms):
    return datetime.fromisoformat(f"{DAY}T{hms}")


def load_branches(con, events=EVENTS):
    """Simula lo que cargarian PostgreSQL e Iceberg para el lote sin errores."""
    seen, metrics = set(), defaultdict(lambda: [0, 0.0])
    for case, tid, hms, etype, amount in events:
        if case.startswith("invalid") or case == "duplicate" or tid in seen:
            continue
        seen.add(tid)
        con.execute("INSERT INTO rc_pg VALUES (?, ?, ?, ?)", [tid, etype, Decimal(amount), f"{DAY} {hms}+00"])
        if case in ("valid", "out_of_order"):
            window = rb.window_of(ts(hms), W)
            metrics[(window, etype)][0] += 1
            metrics[(window, etype)][1] += float(amount)  # DOUBLE como en Iceberg
        elif case == "late":
            con.execute("INSERT INTO rc_late VALUES (?, ?, ?, ?)", [tid, etype, float(amount), ts(hms)])
    for (window, etype), (count, amount) in metrics.items():
        end = window + timedelta(seconds=W)
        con.execute("INSERT INTO rc_metrics VALUES (?, ?, ?, ?, ?, ?)", [window, end, etype, count, amount,
                                                                       amount / count])


class ReconcileSqlTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.manifest = write_manifest(self.tmp.name)
        self.expected, self.excluded, _ = rb.expected_from_manifests([self.manifest], W, FROM, TO)
        self.con = duckdb.connect(":memory:")
        self.con.execute("SET TimeZone = 'UTC'")
        rb.create_work_tables(self.con)
        rb.load_expected(self.con, self.expected, self.excluded)
        load_branches(self.con)

    def tearDown(self):
        self.con.close()
        self.tmp.cleanup()

    def run_sql(self, window_from=FROM, window_to=TO, has_expected=True):
        return {(r["window_start_utc"][11:16], r["event_type"]): r
                for r in rb.reconcile(self.con, window_from, window_to, W, has_expected)}

    def test_ok_and_expected_absence_is_not_mismatch(self):
        rows = self.run_sql()
        self.assertEqual(set(rows), {("11:59", "PURCHASE"), ("12:00", "PURCHASE"),
                                     ("12:00", "REFUND"), ("12:01", "PURCHASE")})
        self.assertTrue(all(r["status"] == "OK" for r in rows.values()), rows)
        late_only = rows[("11:59", "PURCHASE")]
        self.assertFalse(late_only["in_metrics"])  # ausencia prevista en transaction_metrics
        self.assertEqual((late_only["pg_count"], late_only["late_count"]), (2, 2))
        self.assertEqual(late_only["diff_amount"], Decimal("0.00"))
        # 0.1 + 0.2 + 1000.0 en DOUBLE no es exactamente 1000.30: el redondeo a centavos evita un falso MISMATCH
        self.assertEqual(rows[("12:00", "PURCHASE")]["metrics_amount"], Decimal("1000.30"))
        totals = rb.summarize(rows.values())
        self.assertEqual((totals["diff_count"], totals["diff_amount"]), (0, Decimal("0.00")))

    def test_unexpected_absence_is_mismatch(self):
        self.con.execute("DELETE FROM rc_metrics WHERE event_type = 'PURCHASE' AND hour(window_start) = 12 "
                         "AND minute(window_start) = 1")
        row = self.run_sql()[("12:01", "PURCHASE")]
        self.assertEqual(row["status"], "MISMATCH")
        self.assertFalse(row["in_metrics"])
        self.assertEqual(row["diff_count"], 2)
        self.assertFalse(row["presence_ok"])

    def test_additional_group_is_detected_even_if_branches_agree(self):
        # El mismo grupo extra en ambas ramas: la conciliacion entre ramas da 0, el esperado no.
        self.con.execute("INSERT INTO rc_pg VALUES ('x1', 'REFUND', 5.00, '2026-12-09 12:01:30+00')")
        self.con.execute("INSERT INTO rc_metrics VALUES ('2026-12-09 12:01:00', '2026-12-09 12:02:00', "
                         "'REFUND', 1, 5.0, 5.0)")
        row = self.run_sql()[("12:01", "REFUND")]
        self.assertEqual((row["diff_count"], row["diff_amount"]), (0, Decimal("0.00")))
        self.assertFalse(row["in_expected"])
        self.assertEqual(row["status"], "MISMATCH")
        self.assertIn("grupo no esperado", row["detail"])

    def test_count_difference(self):
        self.con.execute("INSERT INTO rc_pg VALUES ('x2', 'REFUND', 0.00, '2026-12-09 12:00:45+00')")
        row = self.run_sql()[("12:00", "REFUND")]
        self.assertEqual((row["diff_count"], row["diff_amount"]), (1, Decimal("0.00")))
        self.assertEqual(row["status"], "MISMATCH")
        self.assertIn("conteo entre ramas", row["detail"])

    def test_amount_difference_of_one_cent(self):
        self.con.execute("UPDATE rc_metrics SET total_amount = total_amount + 0.01 WHERE event_type = 'REFUND'")
        row = self.run_sql()[("12:00", "REFUND")]
        self.assertEqual(row["diff_amount"], Decimal("-0.01"))
        self.assertEqual(row["status"], "MISMATCH")
        self.assertIn("importe entre ramas", row["detail"])

    def test_floating_point_noise_below_a_cent_is_ok(self):
        self.con.execute("UPDATE rc_metrics SET total_amount = total_amount + 1e-9")
        self.assertTrue(all(r["status"] == "OK" for r in self.run_sql().values()))

    def test_branches_agree_but_differ_from_expected(self):
        # Ambas ramas pierden la misma transaccion: entre ramas cuadra, contra el manifiesto no.
        self.con.execute("DELETE FROM rc_pg WHERE transaction_id = 'a4'")
        self.con.execute("DELETE FROM rc_metrics WHERE event_type = 'REFUND'")
        rows = self.run_sql()
        row = rows[("12:00", "REFUND")]
        self.assertEqual((row["diff_count"], row["in_pg"], row["in_metrics"]), (0, False, False))
        self.assertEqual(row["status"], "MISMATCH")

    def test_open_window_is_excluded_by_explicit_upper_bound(self):
        # Evento valido (no de avance) en la ventana 12:02, todavia abierta: Flink no la emitio.
        self.con.execute("INSERT INTO rc_pg VALUES ('o1', 'PURCHASE', 9.00, '2026-12-09 12:02:30+00')")
        self.assertNotIn(("12:02", "PURCHASE"), self.run_sql())
        self.assertTrue(all(r["status"] == "OK" for r in self.run_sql().values()))
        widened = self.run_sql(window_to=datetime(2026, 12, 9, 12, 3))
        self.assertEqual(widened[("12:02", "PURCHASE")]["status"], "MISMATCH")
        self.assertEqual(widened[("12:02", "PURCHASE")]["pg_count"], 1)  # avance excluido por id

    def test_alternate_utc_selection(self):
        # Universo expresado en UTC-3 y evento PostgreSQL con desplazamiento: se normaliza a UTC.
        window_from = rb.parse_utc("2026-12-09T09:00:00-03:00", W)
        window_to = rb.parse_utc("2026-12-09T12:02:00Z", W)
        self.assertEqual(window_from, datetime(2026, 12, 9, 12, 0))
        self.con.execute("UPDATE rc_pg SET event_time = '2026-12-09 09:01:50-03' WHERE transaction_id = 'a6'")
        rows = self.run_sql(window_from, window_to)
        self.assertEqual(set(rows), {("12:00", "PURCHASE"), ("12:00", "REFUND"), ("12:01", "PURCHASE")})
        self.assertTrue(all(r["status"] == "OK" for r in rows.values()))

    def test_without_manifest_only_compares_branches(self):
        self.con.execute("DELETE FROM rc_expected")
        rows = self.run_sql(has_expected=False)
        self.assertTrue(all(r["status"] == "OK" and r["expected_ok"] is None for r in rows.values()))

    def test_weighted_averages_with_late_only_group(self):
        rows = self.run_sql()
        late_only = rows[("11:59", "PURCHASE")]
        # Sin agregado Iceberg: el promedio combinado sale solo de los tardios (300.30 / 2).
        self.assertEqual((late_only["pg_avg"], late_only["combined_avg"], late_only["exp_avg"]),
                         (Decimal("150.15"), Decimal("150.15"), Decimal("150.15")))
        self.assertEqual(rows[("12:00", "PURCHASE")]["pg_avg"], Decimal("333.43"))  # 1000.30 / 3
        self.assertTrue(all(r["avg_branches_ok"] and r["avg_expected_ok"] for r in rows.values()))

    def test_two_metric_rows_are_weighted_not_averaged(self):
        # El grupo 12:00 PURCHASE (3 / 1000.30) llega partido en dos filas con promedios
        # muy distintos: promediar promedios daria (0.15 + 1000.00) / 2 = 500.08.
        self.con.execute("DELETE FROM rc_metrics WHERE event_type = 'PURCHASE' AND minute(window_start) = 0")
        self.con.execute("INSERT INTO rc_metrics VALUES ('2026-12-09 12:00:00', '2026-12-09 12:01:00', "
                         "'PURCHASE', 2, 0.30000000000000004, 0.15000000000000002), "
                         "('2026-12-09 12:00:00', '2026-12-09 12:01:00', 'PURCHASE', 1, 1000.0, 1000.0)")
        row = self.run_sql()[("12:00", "PURCHASE")]
        self.assertEqual((row["metrics_rows"], row["combined_avg"]), (2, Decimal("333.43")))
        self.assertEqual(row["status"], "SPLIT")  # promedio ponderado correcto, pero agregado partido

    def test_split_is_not_ok_and_is_distinguished_from_mismatch(self):
        # Escenario del watermark tras restaurar Flink: la ventana 12:01 PURCHASE (a5, a6)
        # emitida dos veces con conteos parciales. Totales y promedios coinciden entre ramas.
        self.con.execute("DELETE FROM rc_metrics WHERE event_type = 'PURCHASE' AND minute(window_start) = 1")
        self.con.execute("INSERT INTO rc_metrics VALUES ('2026-12-09 12:01:00', '2026-12-09 12:02:00', "
                         "'PURCHASE', 1, 10.01, 10.01), "
                         "('2026-12-09 12:01:00', '2026-12-09 12:02:00', 'PURCHASE', 1, 20.02, 20.02)")
        rows = self.run_sql()
        split = rows[("12:01", "PURCHASE")]
        self.assertEqual((split["diff_count"], split["diff_amount"], split["metrics_rows"]),
                         (0, Decimal("0.00"), 2))
        self.assertTrue(split["avg_branches_ok"] and split["expected_ok"] and split["presence_ok"])
        self.assertEqual(split["status"], "SPLIT")
        self.assertIn("agregado parcial Iceberg (2 filas)", split["detail"])
        self.assertTrue(all(r["status"] == "OK" for key, r in rows.items() if key != ("12:01", "PURCHASE")))
        self.assertEqual(rb.overall_status(list(rows.values()), True, True), "SPLIT")
        self.assertEqual(rb.EXIT_CODES["SPLIT"], 3)
        # Con una diferencia real en otro grupo prevalece MISMATCH; el SPLIT se conserva por grupo.
        self.con.execute("DELETE FROM rc_pg WHERE transaction_id = 'a4'")
        rows = self.run_sql()
        self.assertEqual(rows[("12:00", "REFUND")]["status"], "MISMATCH")
        self.assertEqual(rows[("12:01", "PURCHASE")]["status"], "SPLIT")
        self.assertEqual(rb.overall_status(list(rows.values()), True, True), "MISMATCH")
        self.assertEqual(rb.overall_status(list(rows.values()), True, False), "UNSTABLE")
        # Un grupo partido que ademas difiere es MISMATCH y el detalle conserva las filas.
        self.con.execute("UPDATE rc_metrics SET transaction_count = 2 "
                         "WHERE event_type = 'PURCHASE' AND minute(window_start) = 1 AND total_amount < 15")
        both = self.run_sql()[("12:01", "PURCHASE")]
        self.assertEqual(both["status"], "MISMATCH")
        self.assertIn("agregado parcial Iceberg (2 filas)", both["detail"])

    def test_stored_average_incoherent_is_mismatch(self):
        self.con.execute("UPDATE rc_metrics SET average_amount = average_amount + 0.01 WHERE event_type = 'REFUND'")
        row = self.run_sql()[("12:00", "REFUND")]
        self.assertEqual((row["diff_count"], row["diff_amount"]), (0, Decimal("0.00")))
        self.assertFalse(row["metrics_avg_stored_ok"])
        self.assertEqual(row["status"], "MISMATCH")
        self.assertIn("promedio almacenado Iceberg", row["detail"])

    def test_advance_inside_universe_counts_as_valid(self):
        # Un lote posterior cerro la ventana 12:02: los avances de este lote pasan a ser validos.
        to = datetime(2026, 12, 9, 12, 3)
        expected, excluded, _ = rb.expected_from_manifests([self.manifest], W, FROM, to)
        self.assertEqual(excluded, [])
        by_key = {(w.strftime("%H:%M"), t): v for (w, t, *v) in expected}
        self.assertEqual(by_key[("12:02", "PURCHASE")], [2, Decimal("15.00"), 2, Decimal("15.00"), 0, Decimal("0")])

    def test_excluded_ids_are_checked(self):
        checks = rb.check_excluded(self.con, FROM, TO, W)
        self.assertEqual([c["transaction_id"] for c in checks], ["adv-0", "adv-1"])
        self.assertTrue(all(c["ok"] and c["window_start_utc"] == "2026-12-09T12:02:00Z" for c in checks))
        self.con.execute("DELETE FROM rc_pg WHERE transaction_id = 'adv-1'")
        self.assertFalse(rb.check_excluded(self.con, FROM, TO, W)[1]["ok"])


class ManifestTest(unittest.TestCase):
    def test_expected_rows_and_exclusions(self):
        with tempfile.TemporaryDirectory() as tmp:
            rows, excluded, info = rb.expected_from_manifests([write_manifest(tmp)], W, FROM, TO)
        by_key = {(w.strftime("%H:%M"), t): v for (w, t, *v) in rows}
        self.assertEqual(excluded, ["adv-0", "adv-1"])
        self.assertEqual(by_key[("11:59", "PURCHASE")],
                         [2, Decimal("300.30"), 0, Decimal("0"), 2, Decimal("300.30")])
        self.assertEqual(by_key[("12:00", "REFUND")][:2], [1, Decimal("50.00")])  # duplicado no suma
        self.assertNotIn(("12:02", "PURCHASE"), by_key)
        self.assertEqual(info["records"], len(EVENTS))
        self.assertEqual(info["postgres_rows"], 10)  # 8 unicos validos/tardios + 2 avances

    def test_cumulative_manifests_accept_cross_batch_duplicate(self):
        later = [("valid", "b1", "12:03:10", "REFUND", "40.00"),
                 ("duplicate", "a1", "12:00:05", "PURCHASE", "0.10"),  # duplicado exacto del lote anterior
                 ("advance", "adv2-0", "12:04:15", "PURCHASE", "1.00")]
        with tempfile.TemporaryDirectory() as tmp:
            first = write_manifest(tmp)
            second = Path(tmp) / "second"
            second.mkdir()
            rows, excluded, info = rb.expected_from_manifests(
                [first, write_manifest(second, later)], W, FROM, datetime(2026, 12, 9, 12, 4))
        by_key = {(w.strftime("%H:%M"), t): v for (w, t, *v) in rows}
        self.assertEqual(excluded, ["adv2-0"])  # solo el avance cuya ventana sigue abierta
        self.assertEqual(by_key[("12:02", "PURCHASE")][:2], [2, Decimal("15.00")])
        self.assertEqual(by_key[("12:00", "PURCHASE")][:2], [3, Decimal("1000.30")])  # el duplicado no suma
        self.assertEqual(info["postgres_rows"], 12)

    def test_freshness(self):
        mv = {"rows": 49, "max_arrival_utc": "2026-12-09T13:47:53+00:00"}
        good = {"refresh_id": 1, "finished_utc": "x", "row_count": 49, "max_arrival_utc": mv["max_arrival_utc"]}
        self.assertTrue(rb.evaluate_freshness(good, mv, 49)["ok"])
        self.assertFalse(rb.evaluate_freshness(None, mv)["ok"])
        self.assertFalse(rb.evaluate_freshness({**good, "row_count": 44}, mv)["ok"])  # vista y bitacora distintas
        self.assertFalse(rb.evaluate_freshness({**good, "max_arrival_utc": "2026-12-09T13:40:00+00:00"}, mv)["ok"])
        self.assertFalse(rb.evaluate_freshness(good, mv, 64)["ok"])  # faltan filas de un lote nuevo

    def test_duplicate_must_match_original(self):
        events = EVENTS + [("duplicate", "a5", "12:01:20", "PURCHASE", "99.99")]
        with tempfile.TemporaryDirectory() as tmp, self.assertRaises(rb.ConfigError):
            rb.expected_from_manifests([write_manifest(tmp, events)], W, FROM, TO)

    def test_expected_txt_crosscheck(self):
        with tempfile.TemporaryDirectory() as tmp:
            rows, _, _ = rb.expected_from_manifests([write_manifest(tmp)], W, FROM, TO)
            txt = Path(tmp) / "expected.txt"
            lines = ["ventana tipo PG n ...",
                     "11:59   PURCHASE     2       300.30       0             0      2       300.30 True",
                     "12:00   PURCHASE     3      1000.30       3       1000.30      0            0 True",
                     "12:00   REFUND       1        50.00       1         50.00      0            0 True",
                     "12:01   PURCHASE     2        30.03       2         30.03      0            0 True"]
            txt.write_text("\n".join(lines) + "\n", encoding="utf-8")
            self.assertTrue(rb.crosscheck_expected_txt(rows, rb.parse_expected_txt(txt), FROM, TO)[0])
            txt.write_text("\n".join(lines + [
                "12:01   REFUND       1         5.00       1          5.00      0            0 True"]) + "\n",
                encoding="utf-8")
            self.assertFalse(rb.crosscheck_expected_txt(rows, rb.parse_expected_txt(txt), FROM, TO)[0])


class SafetyTest(unittest.TestCase):
    def test_s3_endpoint_only_loopback(self):
        self.assertEqual(rb.validate_s3_endpoint("http://127.0.0.1:4571"), "127.0.0.1:4571")
        self.assertEqual(rb.validate_s3_endpoint("http://localhost:4571/"), "localhost:4571")
        for bad in ("https://127.0.0.1:4571", "http://s3.amazonaws.com:80", "http://127.0.0.1",
                    "http://10.0.0.5:4566", "http://test:test@127.0.0.1:4571", "http://127.0.0.1:4571/x",
                    "127.0.0.1:4571", ""):
            with self.subTest(bad=bad), self.assertRaises(rb.ConfigError):
                rb.validate_s3_endpoint(bad)

    def test_postgres_only_loopback_and_reader_role(self):
        rb.validate_pg("127.0.0.1", 5436, "duckdb_app")
        for host, user in (("db.example.com", "duckdb_app"), ("127.0.0.1", "postgres"),
                           ("127.0.0.1", "ingestion_app")):
            with self.subTest(host=host, user=user), self.assertRaises(rb.ConfigError):
                rb.validate_pg(host, 5436, user)

    def test_universe_bounds_require_zone_and_alignment(self):
        for bad in ("2026-12-09T12:00:00", "2026-12-09T12:00:30Z", "no-fecha"):
            with self.subTest(bad=bad), self.assertRaises(rb.ConfigError):
                rb.parse_utc(bad, W)

    def test_config_errors_exit_2_without_network(self):
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            code = rb.main(["--pg-port", "5436", "--s3-endpoint", "http://s3.amazonaws.com:80",
                            "--window-from", "2026-12-09T11:59:00Z", "--window-to", "2026-12-09T12:02:00Z"])
        self.assertEqual(code, rb.EXIT_ERROR)
        self.assertIn("debe ser loopback", stderr.getvalue())

    def test_unexpected_errors_never_show_the_password(self):
        stderr = io.StringIO()
        with mock.patch.dict(os.environ, {"DUCKDB_DB_PASSWORD": "s3cr3t-value"}), \
                mock.patch.object(rb, "run", side_effect=RuntimeError("fallo con password=s3cr3t-value")), \
                redirect_stderr(stderr):
            self.assertEqual(rb.main([]), rb.EXIT_ERROR)
        self.assertNotIn("s3cr3t-value", stderr.getvalue())
        self.assertIn("***", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
