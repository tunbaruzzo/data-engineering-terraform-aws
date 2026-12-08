# ============================================================
# TESTS DEL PRODUCTOR CONSOLIDADO DEL CAPSTONE
# ============================================================
# Pruebas sin red: generacion, serializacion, reproducibilidad, casos
# controlados, aislamiento del endpoint y modo generate.
# Uso: .venv\Scripts\python.exe -m unittest tests.test_capstone_producer -v

import io
import json
import os
import re
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "producer"))

import capstone_producer as cp  # noqa: E402

BASE = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
FULL = cp.GenerationConfig(count=60, seed=7, base_time=BASE, duplicates=5, out_of_order=6,
                           late=4, invalid=7)


def events(records, case):
    return [json.loads(r["data"]) for r in records if r["case"] == case]


class TestGeneration(unittest.TestCase):

    def setUp(self):
        self.records = cp.generate_batch(FULL)

    def test_counts_per_case(self):
        summary = cp.summarize(self.records, FULL)
        self.assertEqual(summary["records"], 60 + 5 + 6 + 4 + 7)
        cases = [r["case"] for r in self.records]
        for case, expected in (("valid", 60), ("duplicate", 5), ("out_of_order", 6), ("late", 4), ("invalid", 7)):
            self.assertEqual(cases.count(case), expected, case)
        self.assertEqual(summary["unique_valid_transactions"], 70)

    def test_batch_consistency(self):
        self.assertEqual(cp.validate_batch(self.records, FULL), [])

    def test_reproducible_with_same_seed(self):
        self.assertEqual(self.records, cp.generate_batch(FULL))

    def test_different_seed_changes_batch(self):
        other = cp.generate_batch(cp.GenerationConfig(**{**FULL.__dict__, "seed": 8}))
        self.assertNotEqual([r["data"] for r in self.records], [r["data"] for r in other])

    def test_deterministic_uuid_ids(self):
        ids = [e["transaction_id"] for e in events(self.records, "valid")]
        self.assertEqual(len(set(ids)), 60)
        self.assertEqual(ids[0], str(cp.uuid.uuid5(cp.ID_NAMESPACE, "7:0")))

    def test_purchase_and_refund(self):
        types = {e["event_type"] for e in events(self.records, "valid")}
        self.assertEqual(types, {"PURCHASE", "REFUND"})
        only = cp.generate_batch(cp.GenerationConfig(count=10, base_time=BASE, refund_ratio=0.0))
        self.assertEqual({json.loads(r["data"])["event_type"] for r in only}, {"PURCHASE"})

    def test_contract_valid_cases(self):
        for case in cp.VALID_CASES:
            for event in events(self.records, case):
                self.assertTrue(cp.is_contract_event(event), case)

    def test_each_invalid_kind_rejected(self):
        invalid = [r for r in self.records if r["case"] == "invalid"]
        self.assertEqual(sorted(r["invalid_kind"] for r in invalid), sorted(cp.INVALID_KINDS))
        for r in invalid:
            try:
                event = json.loads(r["data"])
            except json.JSONDecodeError:
                event = None
            self.assertFalse(cp.is_contract_event(event), r["invalid_kind"])

    def test_duplicates_are_exact_and_after_original(self):
        first_seen = {}
        for r in self.records:
            if r["case"] in ("valid", "out_of_order", "late"):
                first_seen[r["transaction_id"]] = (r["seq"], r["data"])
            if r["case"] == "duplicate":
                seq, data = first_seen[r["duplicate_of"]]
                self.assertLess(seq, r["seq"])
                self.assertEqual(data, r["data"])
                self.assertEqual(r["partition_key"], r["duplicate_of"])

    def test_temporal_cases_respect_parameters(self):
        cfg = cp.GenerationConfig(count=30, seed=3, base_time=BASE, out_of_order=3, late=2,
                                  window_seconds=30, watermark_seconds=5)
        records = cp.generate_batch(cfg)
        self.assertEqual(cp.validate_batch(records, cfg), [])
        for r in records:
            if r["case"] == "out_of_order":
                self.assertLess(r["delay_ms"], 5000)
            if r["case"] == "late":
                self.assertEqual(r["lag_seconds"], 5 + 30 + 5)

    def test_timestamp_format_compatible_with_flink_and_consumer(self):
        pattern = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}\+00:00$")
        for case in cp.VALID_CASES:
            for event in events(self.records, case):
                self.assertRegex(event["timestamp"], pattern)
                self.assertEqual(datetime.fromisoformat(event["timestamp"]).utcoffset(), timedelta(0))

    def test_partition_key_strategies(self):
        fixed = cp.generate_batch(cp.GenerationConfig(count=10, base_time=BASE, partition_key="fixed"))
        self.assertEqual({r["partition_key"] for r in fixed}, {"capstone-fixed"})
        self.assertEqual(len({r["hash_half"] for r in fixed}), 1)
        by_user = cp.generate_batch(cp.GenerationConfig(count=10, base_time=BASE, partition_key="user_id"))
        self.assertTrue(all(r["partition_key"].startswith("user_") for r in by_user))
        halves = cp.summarize(self.records, FULL)["hash_halves_estimate"]
        self.assertEqual(set(halves), {"lower", "upper"})

    def test_invalid_configuration_rejected(self):
        for kwargs in ({"count": 0}, {"duplicates": 99, "count": 5}, {"refund_ratio": 1.5},
                       {"base_time": datetime(2026, 1, 1)}, {"partition_key": "random"},
                       {"out_of_order": 1, "watermark_seconds": 0}, {"max_amount": 60000}):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValueError):
                    cp.generate_batch(cp.GenerationConfig(**{"base_time": BASE, **kwargs}))


class TestIsolation(unittest.TestCase):

    def test_endpoint_is_always_loopback(self):
        self.assertEqual(cp.local_endpoint(4570), "http://127.0.0.1:4570")
        for port in (80, 70000):
            with self.assertRaises(ValueError):
                cp.local_endpoint(port)

    def test_protected_and_invalid_projects(self):
        cp.check_project("data-engineering-capstone-gen3")
        for project in ("data-engineering-capstone-final", "data-engineering-capstone-rebuild",
                        "data-engineering-local", "Bad Name", ""):
            with self.subTest(project=project):
                with self.assertRaises(ValueError):
                    cp.check_project(project)

    def test_environment_accepts_matching_session(self):
        env = {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test", "AWS_REGION": "us-east-1",
               "AWS_ENDPOINT_URL_KINESIS": "http://127.0.0.1:4570/", "HTTPS_PROXY": "http://proxy:3128"}
        cp.isolate_environment(env, "http://127.0.0.1:4570", "us-east-1")
        self.assertNotIn("HTTPS_PROXY", env)
        self.assertEqual(env["AWS_CONFIG_FILE"], os.devnull)
        self.assertEqual(env["AWS_EC2_METADATA_DISABLED"], "true")

    def test_environment_rejects_ambiguous_configuration(self):
        cases = ({"AWS_PROFILE": "personal"}, {"AWS_SESSION_TOKEN": "x"},
                 {"AWS_ACCESS_KEY_ID": "AKIAEXAMPLE"}, {"AWS_REGION": "sa-east-1"},
                 {"AWS_ENDPOINT_URL": "https://kinesis.us-east-1.amazonaws.com"},
                 {"AWS_ENDPOINT_URL_KINESIS": "http://127.0.0.1:4568"})
        for env in cases:
            with self.subTest(env=list(env)):
                with self.assertRaises(ValueError):
                    cp.isolate_environment(dict(env), "http://127.0.0.1:4570", "us-east-1")

    def test_container_check(self):
        def runner(payload, ids="abc\n"):
            def run(cmd, **kwargs):
                out = ids if cmd[1] == "ps" else json.dumps([payload])
                return mock.Mock(stdout=out)
            return run
        good = {"State": {"Status": "running", "Health": {"Status": "healthy"}},
                "NetworkSettings": {"Ports": {"4566/tcp": [{"HostIp": "127.0.0.1", "HostPort": "4570"}]}}}
        cp.check_localstack_container("p", 4570, run=runner(good))
        with self.assertRaises(ValueError):
            cp.check_localstack_container("p", 4568, run=runner(good))
        with self.assertRaises(ValueError):
            cp.check_localstack_container("p", 4570, run=runner(good, ids="a\nb\n"))
        unhealthy = {**good, "State": {"Status": "running", "Health": {"Status": "starting"}}}
        with self.assertRaises(ValueError):
            cp.check_localstack_container("p", 4570, run=runner(unhealthy))


class TestCommandLine(unittest.TestCase):

    def test_generate_writes_new_file_without_network(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "lote.jsonl"
            argv = ["generate", "--count", "12", "--seed", "1", "--base-time", "2026-12-08T12:00:00+00:00",
                    "--duplicates", "2", "--late", "1", "--invalid", "2", "--output", str(out)]
            with mock.patch("boto3.Session", side_effect=AssertionError("sin red")), \
                    mock.patch("subprocess.run", side_effect=AssertionError("sin docker")), \
                    mock.patch("sys.stdout", new_callable=io.StringIO):
                self.assertEqual(cp.main(argv), 0)
                lines = out.read_text(encoding="utf-8").splitlines()
                self.assertEqual(len(lines), 17)
                # Nunca sobrescribe un archivo existente.
                with mock.patch("sys.stderr", new_callable=io.StringIO):
                    self.assertEqual(cp.main(argv), 1)

    def test_publish_guards_before_network(self):
        base = ["publish", "--count", "5", "--base-time", "2026-12-08T12:00:00+00:00"]
        attempts = (
            base,
            base + ["--project", "data-engineering-capstone-final", "--localstack-port", "4568", "--confirm-publish"],
            base + ["--project", "data-engineering-capstone-gen3", "--localstack-port", "4570"],
            base + ["--project", "data-engineering-capstone-gen3", "--localstack-port", "4570",
                    "--confirm-publish", "--invalid", "1", "--publish-log", "x.jsonl"],
        )
        for argv in attempts:
            with self.subTest(argv=argv[5:]):
                with mock.patch("boto3.Session", side_effect=AssertionError("sin red")), \
                        mock.patch("subprocess.run", side_effect=AssertionError("sin docker")), \
                        mock.patch("sys.stdout", new_callable=io.StringIO), \
                        mock.patch("sys.stderr", new_callable=io.StringIO):
                    self.assertEqual(cp.main(argv), 1)


if __name__ == "__main__":
    unittest.main()
