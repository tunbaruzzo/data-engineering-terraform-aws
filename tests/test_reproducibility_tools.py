# ============================================================
# PRUEBAS SIN RED - AUXILIARES DE REPRODUCIBILIDAD (corrida 1.7)
# ============================================================
#
# scripts/independent_expected.py, scripts/publish_manifest.py y
# scripts/verify_bronze.py. Los fixtures son los lotes reales de la corrida
# definitiva, regenerados en memoria con el productor (deterministas; sus
# huellas se comprueban). No hay Kinesis, S3, PostgreSQL ni Docker.
#
# Ejecucion: .venv\Scripts\python.exe -B -m pytest -q tests\test_reproducibility_tools.py

import contextlib
import io
import json
import re
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "producer"))
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "app"))

import capstone_producer as producer  # noqa: E402
import independent_expected as ie  # noqa: E402
import publish_manifest as pm  # noqa: E402
import verify_bronze as vb  # noqa: E402

LOTES = {
    "lote-01": (["--count", "40", "--seed", "2026", "--base-time", "2026-12-09T12:00:30Z", "--duplicates", "4",
                 "--out-of-order", "4", "--late", "3", "--invalid", "7", "--close-window"],
                "276f47d0c1fc9db15512d960da4af4e159b2991998e7e52a72819fad166542df"),
    "lote-02": (["--count", "12", "--seed", "2027", "--base-time", "2026-12-09T12:03:15Z", "--duplicates", "1",
                 "--out-of-order", "1", "--late", "0", "--invalid", "0", "--close-window"],
                "2e7b05671365469cc1c990b4912b9bf9da4baa78cb5fd2aa41f46d5148657771"),
    "lote-03": (["--count", "8", "--seed", "2028", "--base-time", "2026-12-09T12:05:15Z", "--duplicates", "1",
                 "--out-of-order", "1", "--late", "2", "--invalid", "0", "--close-window"],
                "b28e128a0cb46586863c9002444a2a81835a465408c70f4d78a040e54a123211"),
}
DUP_TX = "e69bbfde-a2a7-5a3d-b42c-a2f11fe2c584"
DUP_FINGERPRINT = "04ffac4dbe0c58ee26366dfc26430eaa53051ff40dd34511731c786eb1390939"
ROW = re.compile(r"^(\d{2}:\d{2})\s+([A-Z_]+)\s+(\d+)\s+([\d.]+)\s+(\d+)\s+([\d.]+)\s+(\d+)\s+([\d.]+)\s+True$")


def quiet(func, *args, **kwargs):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = func(*args, **kwargs)
    return code, out.getvalue(), err.getvalue()


class Fixtures(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        base = Path(cls.tmp.name)
        cls.paths = {}
        for name, (args, fingerprint) in LOTES.items():
            path = base / name / "manifest.jsonl"
            path.parent.mkdir()
            code, _, err = quiet(producer.main, ["generate", *args, "--output", str(path)])
            assert code == 0, err
            records = pm.read_manifest(path)
            assert producer.batch_fingerprint(records) == fingerprint, name
            cls.paths[name] = path
        cls.dup = base / "lote-02" / "manifest-dup-lote01.jsonl"
        code, _, err = quiet(pm.main, ["duplicate", "--manifest", str(cls.paths["lote-01"]),
                                       "--transaction-id", DUP_TX, "--source-label", "lote-01",
                                       "--output", str(cls.dup)])
        assert code == 0, err

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def all_manifests(self):
        return [self.paths["lote-01"], self.paths["lote-02"], self.dup, self.paths["lote-03"]]


class IndependentExpectedTest(Fixtures):
    def rows(self, windows, manifests):
        code, out, err = quiet(ie.main, ["--windows", windows, *sum((["--manifest", str(m)] for m in manifests), [])])
        self.assertEqual(code, 0, err)
        return {(m[1], m[2]): (int(m[3]), m[4], int(m[5]), m[6], int(m[7]), m[8])
                for m in (ROW.match(line) for line in out.splitlines()) if m}

    def test_lote01_matches_the_reconciled_run(self):
        self.assertEqual(self.rows("11:59,12:00,12:01", [self.paths["lote-01"]]), {
            ("11:59", "PURCHASE"): (3, "8350.45", 0, "0.00", 3, "8350.45"),
            ("12:00", "PURCHASE"): (29, "79211.29", 29, "79211.29", 0, "0.00"),
            ("12:00", "REFUND"): (4, "11587.00", 4, "11587.00", 0, "0.00"),
            ("12:01", "PURCHASE"): (7, "19980.68", 7, "19980.68", 0, "0.00"),
            ("12:01", "REFUND"): (4, "12286.03", 4, "12286.03", 0, "0.00"),
        })

    def test_cumulative_run_including_restored_window(self):
        rows = self.rows("12:02,12:03,12:04,12:05", self.all_manifests())
        self.assertEqual(rows[("12:03", "PURCHASE")], (9, "19199.70", 9, "19199.70", 0, "0.00"))
        self.assertEqual(rows[("12:04", "PURCHASE")], (2, "3792.39", 1, "2844.37", 1, "948.02"))
        self.assertEqual(rows[("12:04", "REFUND")], (2, "7341.82", 1, "2943.67", 1, "4398.15"))
        self.assertEqual(rows[("12:05", "PURCHASE")], (7, "15752.70", 7, "15752.70", 0, "0.00"))
        self.assertNotIn(("12:06", "PURCHASE"), rows)          # ventana abierta no declarada

    def test_duplicates_and_invalid_are_excluded(self):
        manifests = [pm.read_manifest(p) for p in self.all_manifests()]
        groups = ie.expected_groups(manifests)
        self.assertEqual(sum(g[0] for g in groups.values()), 77)   # filas PostgreSQL de la corrida
        self.assertEqual(sum(g[4] for g in groups.values()), 5)    # tardios

    def test_output_is_accepted_by_the_reconciliation_parser(self):
        import reconcile_batch as rb
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "expected.txt"
            code, _, err = quiet(ie.main, ["--windows", "12:00", "--manifest", str(self.paths["lote-01"]),
                                           "--output", str(out)])
            self.assertEqual(code, 0, err)
            parsed = rb.parse_expected_txt(str(out))
            self.assertEqual(parsed[("12:00", "PURCHASE")][:2], (29, Decimal("79211.29")))
            code, _, _ = quiet(ie.main, ["--windows", "12:00", "--manifest", str(self.paths["lote-01"]),
                                         "--output", str(out)])
            self.assertEqual(code, 1)                              # no sobrescribe

    def test_unknown_window_is_refused(self):
        code, _, err = quiet(ie.main, ["--windows", "09:00", "--manifest", str(self.paths["lote-01"])])
        self.assertEqual(code, 1)
        self.assertIn("09:00", err)

    def test_is_independent_of_the_code_under_validation(self):
        source = (ROOT / "scripts" / "independent_expected.py").read_text(encoding="utf-8")
        imports = re.findall(r"^\s*(?:import|from)\s+([\w.]+)", source, re.MULTILINE)
        for forbidden in ("capstone_producer", "reconcile_batch", "event_contract", "common"):
            self.assertNotIn(forbidden, imports)
        self.assertNotIn("sys.path", source)


class PublishManifestTest(Fixtures):
    def test_duplicate_is_the_exact_record_of_the_run(self):
        records = pm.read_manifest(self.dup)
        self.assertEqual(producer.batch_fingerprint(records), DUP_FINGERPRINT)
        original = next(r for r in pm.read_manifest(self.paths["lote-01"]) if r["transaction_id"] == DUP_TX)
        self.assertEqual((records[0]["data"], records[0]["partition_key"]),
                         (original["data"], original["partition_key"]))
        self.assertEqual((records[0]["case"], records[0]["phase"]), ("duplicate", "recovery_dup"))

    def run_publish(self, *extra, fingerprint=DUP_FINGERPRINT):
        args = ["publish", "--manifest", str(self.dup), "--expect-fingerprint", fingerprint,
                "--project", "data-engineering-capstone-selftest", "--localstack-port", "4599",
                "--publish-log", str(Path(self.tmp.name) / "never.jsonl"), *extra]
        with mock.patch.object(pm.producer, "publish", return_value=1) as publish:
            code, out, err = quiet(pm.main, args)
        return code, publish, err

    def test_publish_requires_explicit_confirmation(self):
        code, publish, err = self.run_publish()
        self.assertEqual(code, 1)
        publish.assert_not_called()
        self.assertIn("--confirm-publish", err)

    def test_publish_requires_the_expected_fingerprint(self):
        code, publish, err = self.run_publish("--confirm-publish", fingerprint="0" * 64)
        self.assertEqual(code, 1)
        publish.assert_not_called()

    def test_publish_delegates_to_the_producer_controls(self):
        code, publish, _ = self.run_publish("--confirm-publish")
        self.assertEqual(code, 0)
        records, args = publish.call_args.args
        self.assertEqual(len(records), 1)
        self.assertEqual((args.phase, args.allow_invalid, args.send_interval_ms, args.confirm_publish),
                         ("all", False, 0, True))

    def test_producer_blocks_publication_without_confirmation_before_any_network(self):
        args = pm.publish_args(pm.argparse.Namespace(
            localstack_port=4599, project="data-engineering-capstone-selftest", confirm_publish=False,
            allow_invalid=False, publish_log="x", region="us-east-1", stream="s"))
        with mock.patch.object(producer, "isolate_environment") as isolate:
            with self.assertRaises(ValueError):
                producer.publish(pm.read_manifest(self.dup), args)
            isolate.assert_not_called()


class VerifyBronzeTest(Fixtures):
    def objects(self, records, parts=4):
        """Simula Firehose: registros concatenados sin delimitador, en varios objetos."""
        size = -(-len(records) // parts)
        return [(f"bronze/o{i}", "".join(records[i * size:(i + 1) * size])) for i in range(parts)]

    def published(self):
        return [r["data"] for p in self.all_manifests() for r in pm.read_manifest(p)]

    def expected(self):
        return vb.expected_records(self.all_manifests())

    def test_exact_bronze_is_ok_with_truncated_json(self):
        data = self.published()
        self.assertEqual(len(data), 91)
        self.assertTrue(any(not d.endswith("}") for d in data))           # JSON truncado presente
        report = vb.verify(self.expected(), self.objects(data))
        self.assertEqual((report["status"], report["matched_records"], report["missing"],
                          report["extra_multiplicity"]), ("OK", 91, 0, 0))
        self.assertEqual(report["expected_bytes"], report["bronze_bytes"])

    def test_missing_record_is_reported(self):
        data = self.published()
        report = vb.verify(self.expected(), self.objects(data[:10] + data[11:]))
        self.assertEqual((report["status"], report["missing"]), ("DIFERENCIAS", 1))

    def test_delivery_duplicate_is_reported_as_extra_multiplicity(self):
        data = self.published()
        report = vb.verify(self.expected(), self.objects(data + [data[5]]))
        self.assertEqual((report["status"], report["extra_multiplicity"], report["missing"]),
                         ("DIFERENCIAS", 1, 0))

    def test_unrecognized_content_is_reported_with_offset(self):
        data = self.published()
        objects = self.objects(data)
        key, body = objects[0]
        objects[0] = (key, body[:300] + '{"intruso":1}' + body[300:])
        report = vb.verify(self.expected(), objects)
        self.assertEqual(report["status"], "DIFERENCIAS")
        self.assertEqual(report["unrecognized_objects"][0]["key"], key)
        self.assertLessEqual(report["unrecognized_objects"][0]["offset"], 300)

    def test_ambiguous_segmentation_is_not_reported_as_a_match(self):
        expected = vb.collections.Counter({'{"a":': 1, '1}': 1, '{"a":1}': 1})
        report = vb.verify(expected, [("o1", '{"a":1}'), ("o2", '{"a":1}')])
        self.assertEqual(report["status"], "DIFERENCIAS")
        self.assertEqual(report["ambiguous_objects"], ["o1", "o2"])
        self.assertEqual(vb.segment('{"a":1}', sorted(expected, key=len, reverse=True))[0], 2)

    def test_phase_filter(self):
        expected = vb.expected_records([self.paths["lote-01"]], {"main"})
        self.assertEqual(sum(expected.values()), 48)


if __name__ == "__main__":
    unittest.main()
