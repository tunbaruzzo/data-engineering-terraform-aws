# ============================================================
# TESTS DEL CONSUMIDOR CONTINUO Y DEL REFRESCO DE LA VISTA
# ============================================================
# Unitarias (siempre): configuracion y aislamiento, contrato comun, clasificacion
# de errores, backoff, bucle con Kinesis simulado (reutilizacion de iteradores,
# resincronizacion desde checkpoint, iteradores vencidos, reintentos, errores
# permanentes, detencion ordenada).
#
# Integracion (opcionales): PostgreSQL 16 EFIMERO inicializado con
# sql/preentrega06.sql + sql/migrations/001_capstone_pipeline.sql +
# sql/postgres/99_set_passwords.sh. Se activan solo con:
#   CAPSTONE_TEST_PG_EPHEMERAL=1  CAPSTONE_TEST_PG_PORT=<puerto loopback>
#   CAPSTONE_TEST_PG_ADMIN_PASSWORD, CAPSTONE_TEST_INGESTION_PASSWORD,
#   CAPSTONE_TEST_REFRESH_PASSWORD
# Cada prueba usa un stream_name unico: no se borra ni trunca nada.
# Uso: .venv\Scripts\python.exe -B -m unittest tests.test_ingest_consumer -v

import json
import os
import random
import sys
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "ingest-consumer"))
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import consumer_kinesis_postgres as cons  # noqa: E402
import refresh_materialized_view as refresh  # noqa: E402
import psycopg  # noqa: E402
from botocore.exceptions import ClientError, EndpointConnectionError  # noqa: E402
from common import event_contract  # noqa: E402

FIXTURE = ROOT / "tests" / "fixtures" / "contract_cases.jsonl"
T0 = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

HOST_ENV = {
    "KINESIS_ENDPOINT_URL": "http://127.0.0.1:4570",
    "KINESIS_STREAM_NAME": "data-engineering-local-stream",
    "KINESIS_REGION": "us-east-1",
    "INGESTION_DB_HOST": "127.0.0.1",
    "INGESTION_DB_PORT": "5435",
    "POSTGRES_DB": "lakehouse",
    "INGESTION_DB_USER": "ingestion_app",
    "INGESTION_DB_PASSWORD": "test-only",
}
DOCKER_ENV = {**HOST_ENV, "KINESIS_ENDPOINT_URL": "http://localstack:4566",
              "INGESTION_DB_HOST": "postgres", "INGESTION_DB_PORT": "5432"}


def event(n, ts=None, **override):
    body = {"transaction_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"capstone-test-{n}")),
            "user_id": f"user_{n % 7}", "event_type": "PURCHASE", "amount": 10.5 + n,
            "currency": "ARS", "timestamp": (ts or T0 + timedelta(seconds=n)).isoformat()}
    body.update(override)
    return body


def kinesis_record(seq, data, arrival=None):
    raw = data if isinstance(data, bytes) else json.dumps(data).encode("utf-8")
    return {"SequenceNumber": str(seq), "Data": raw,
            "ApproximateArrivalTimestamp": arrival or T0 + timedelta(seconds=1), "PartitionKey": "k"}


def client_error(code):
    return ClientError({"Error": {"Code": code, "Message": "x"}}, "GetRecords")


class FakeKinesis:
    """Kinesis minimo: iteradores 'shard:posicion', paginador de shards, fallos programados."""

    def __init__(self, shards):
        self.shards = shards
        self.expired = set()
        self.failures = []          # excepciones a lanzar en get_records, en orden
        self.iterator_calls = []
        self.get_calls = []

    def get_paginator(self, name):
        assert name == "list_shards"
        fake = self

        class Paginator:
            def paginate(self, StreamName):
                return [{"Shards": [{"ShardId": s} for s in fake.shards]}]
        return Paginator()

    def get_shard_iterator(self, StreamName, ShardId, ShardIteratorType, StartingSequenceNumber=None):
        self.iterator_calls.append((ShardId, ShardIteratorType, StartingSequenceNumber))
        records = self.shards[ShardId]
        if ShardIteratorType == "TRIM_HORIZON":
            pos = 0
        else:
            pos = next((i + 1 for i, r in enumerate(records)
                        if r["SequenceNumber"] == StartingSequenceNumber), len(records))
        return {"ShardIterator": f"{ShardId}:{pos}:{len(self.iterator_calls)}"}

    def get_records(self, ShardIterator, Limit):
        self.get_calls.append(ShardIterator)
        if self.failures:
            raise self.failures.pop(0)
        if ShardIterator in self.expired:
            raise client_error("ExpiredIteratorException")
        shard, pos, _ = ShardIterator.split(":")
        pos = int(pos)
        records = self.shards[shard][pos:pos + Limit]
        new = pos + len(records)
        behind = 1000 if new < len(self.shards[shard]) else 0
        return {"Records": records, "NextShardIterator": f"{shard}:{new}:n",
                "MillisBehindLatest": behind}


def fake_connection():
    conn = mock.MagicMock()
    conn.closed = False
    conn.cursor.return_value.__enter__.return_value.fetchone.return_value = (True,)
    return conn


class StopAfter:
    """Sustituto de sleep: registra pausas y detiene el bucle tras N llamadas."""

    def __init__(self, consumer_ref, calls):
        self.ref = consumer_ref
        self.calls = calls
        self.delays = []

    def __call__(self, delay):
        self.delays.append(delay)
        if len(self.delays) >= self.calls:
            self.ref[0].stop.set()


# ============================================================
# UNITARIAS
# ============================================================

class TestConfiguration(unittest.TestCase):

    def test_host_and_docker_topologies(self):
        self.assertEqual(cons.load_config(HOST_ENV).endpoint, "http://127.0.0.1:4570")
        self.assertEqual(cons.load_config(DOCKER_ENV).db_host, "postgres")

    def test_rejects_non_local_targets(self):
        cases = {
            "aws_endpoint": {"KINESIS_ENDPOINT_URL": "https://kinesis.us-east-1.amazonaws.com"},
            "https": {"KINESIS_ENDPOINT_URL": "https://127.0.0.1:4570"},
            "credentials_in_url": {"KINESIS_ENDPOINT_URL": "http://u:p@127.0.0.1:4570"},
            "remote_host": {"KINESIS_ENDPOINT_URL": "http://10.0.0.5:4566"},
            "no_port": {"KINESIS_ENDPOINT_URL": "http://127.0.0.1"},
            "docker_wrong_port": {**DOCKER_ENV, "KINESIS_ENDPOINT_URL": "http://localstack:4570"},
            "mixed_topology": {"INGESTION_DB_HOST": "postgres", "INGESTION_DB_PORT": "5432"},
            "remote_db": {"INGESTION_DB_HOST": "db.example.com"},
            "wrong_user": {"INGESTION_DB_USER": "postgres"},
            "proxy": {"HTTPS_PROXY": "http://proxy:3128"},
            "too_fast": {"CONSUMER_POLL_INTERVAL_SECONDS": "0.1"},
            "limit": {"CONSUMER_GET_RECORDS_LIMIT": "10001"},
            "backoff": {"CONSUMER_BACKOFF_BASE_SECONDS": "5", "CONSUMER_BACKOFF_MAX_SECONDS": "1"},
            "missing_password": {"INGESTION_DB_PASSWORD": ""},
        }
        for name, override in cases.items():
            with self.subTest(name):
                with self.assertRaises(cons.ConfigError):
                    cons.load_config({**HOST_ENV, **override})

    def test_password_not_in_repr(self):
        self.assertNotIn("test-only", repr(cons.load_config(HOST_ENV)))

    def test_refresh_configuration(self):
        env = {"MV_REFRESH_DB_HOST": "postgres", "MV_REFRESH_DB_PORT": "5432", "POSTGRES_DB": "lakehouse",
               "MV_REFRESH_DB_USER": "mv_refresh_app", "MV_REFRESH_DB_PASSWORD": "test-only"}
        config = refresh.load_config(env)
        self.assertEqual(config.interval, 30.0)
        self.assertNotIn("test-only", repr(config))
        # Compatibilidad PE06: host y puerto de ingesta si faltan los propios.
        legacy = {k: v for k, v in env.items() if not k.startswith("MV_REFRESH_DB_H") and k != "MV_REFRESH_DB_PORT"}
        self.assertEqual(refresh.load_config({**legacy, "INGESTION_DB_HOST": "127.0.0.1",
                                              "INGESTION_DB_PORT": "5435"}).db_port, 5435)
        for override in ({"MV_REFRESH_DB_USER": "ingestion_app"}, {"MV_REFRESH_DB_HOST": "10.1.1.1"},
                         {"MV_REFRESH_INTERVAL_SECONDS": "1"}, {"MV_REFRESH_DB_PORT": "5433"}):
            with self.subTest(override):
                with self.assertRaises(refresh.ConfigError):
                    refresh.load_config({**env, **override})


class TestContractAndPayload(unittest.TestCase):

    def test_consumer_uses_shared_fixture(self):
        cases = [json.loads(line) for line in FIXTURE.read_text(encoding="utf-8").splitlines() if line]
        self.assertGreaterEqual(len(cases), 31)
        for case in cases:
            raw = (__import__("base64").b64decode(case["payload_b64"]) if "payload_b64" in case
                   else case["payload"].encode("utf-8"))
            with self.subTest(case["id"]):
                result = cons.classify_record(kinesis_record(1, raw))
                self.assertEqual(result.valid, case["expected_valid"])
                self.assertEqual(result.reason, case["expected_reason"])
                if case["expected_valid"]:
                    self.assertEqual(result.transaction_id, case["expected_transaction_id"])
                    self.assertEqual(result.event_time_ms, case["expected_event_time_ms"])

    def test_stored_payload_is_canonical(self):
        tid = uuid.uuid4()
        raw = event(1, transaction_id="{" + str(tid).upper() + "}",
                    timestamp="2026-12-08T12:00:00.123456789Z")
        result = cons.classify_record(kinesis_record(1, raw))
        stored = cons.stored_payload(result)
        self.assertEqual(stored["transaction_id"], str(tid))
        self.assertEqual(stored["timestamp"], "2026-12-08T12:00:00.123456+00:00")
        self.assertEqual(set(stored), set(raw))

    def test_parse_kinesis_record_compatibility(self):
        self.assertEqual(cons.parse_kinesis_record(kinesis_record(1, event(1)))["user_id"], "user_1")
        with self.assertRaises(ValueError):
            cons.parse_kinesis_record(kinesis_record(2, b"{no json"))


class TestErrorsAndBackoff(unittest.TestCase):

    def test_classification(self):
        self.assertEqual(cons.classify_error(client_error("ExpiredIteratorException")), "expired")
        for code in ("ProvisionedThroughputExceededException", "LimitExceededException", "InternalFailure"):
            self.assertEqual(cons.classify_error(client_error(code)), "transient", code)
        for code in ("ResourceNotFoundException", "AccessDeniedException", "InvalidArgumentException"):
            self.assertEqual(cons.classify_error(client_error(code)), "permanent", code)
        self.assertEqual(cons.classify_error(EndpointConnectionError(endpoint_url="http://x")), "transient")
        self.assertEqual(cons.classify_error(psycopg.OperationalError("conexion perdida")), "transient")
        self.assertEqual(cons.classify_error(psycopg.errors.InsufficientPrivilege()), "permanent")
        self.assertEqual(cons.classify_error(psycopg.errors.UndefinedTable()), "permanent")
        self.assertEqual(cons.classify_error(psycopg.errors.SerializationFailure()), "transient")
        self.assertEqual(cons.classify_error(cons.LockBusy()), "transient")
        self.assertEqual(cons.classify_error(cons.ConfigError()), "permanent")
        self.assertEqual(cons.classify_error(KeyError("bug")), "permanent")

    def test_backoff_bounds(self):
        rng = random.Random(1)
        for attempt in range(1, 12):
            delay = cons.backoff_delay(attempt, 0.5, 30.0, rng)
            self.assertGreaterEqual(delay, 0)
            self.assertLessEqual(delay, min(30.0, 0.5 * 2 ** (attempt - 1)))

    def test_lock_key_is_stable_bigint(self):
        key = cons.instance_lock_key("s")
        self.assertEqual(key, cons.instance_lock_key("s"))
        self.assertTrue(-2 ** 63 <= key < 2 ** 63)
        self.assertNotEqual(key, cons.instance_lock_key("otro"))


class TestConsumerLoop(unittest.TestCase):

    def setUp(self):
        self.config = cons.load_config({**HOST_ENV, "CONSUMER_MAX_RETRIES": "3"})
        self.kinesis = FakeKinesis({
            "shardId-000000000000": [kinesis_record(10, event(1)), kinesis_record(11, event(2))],
            "shardId-000000000001": [kinesis_record(20, event(3)), kinesis_record(21, b"\xff")],
        })
        self.checkpoints = {}
        self.persisted = []
        self.ref = [None]

        def fake_persist(conn, stream, shard, records, results, fail_before_checkpoint=False):
            self.persisted.append((shard, [r["SequenceNumber"] for r in records]))
            self.checkpoints[shard] = records[-1]["SequenceNumber"]
            return cons.BatchOutcome(inserted=sum(r.valid for r in results),
                                     rejected=sum(not r.valid for r in results),
                                     checkpoint=records[-1]["SequenceNumber"])

        patches = [
            mock.patch.object(cons, "persist_batch", side_effect=fake_persist),
            mock.patch.object(cons, "get_last_checkpoint",
                              side_effect=lambda conn, shard, stream=None: self.checkpoints.get(shard)),
            mock.patch.object(cons, "log_event"),
        ]
        for p in patches:
            self.mock = p.start()
            self.addCleanup(p.stop)
        self.persist_mock = cons.persist_batch

    def consumer(self, stop_after=50):
        sleeper = StopAfter(self.ref, stop_after)
        consumer = cons.Consumer(self.config, self.kinesis, fake_connection, sleep=sleeper,
                                 rng=random.Random(3))
        self.ref[0] = consumer
        return consumer, sleeper

    def test_polls_both_shards_and_reuses_next_iterator(self):
        consumer, _ = self.consumer()
        consumer.run_once()
        consumer.run_once()
        # Primera vuelta: TRIM_HORIZON en ambos shards (sin checkpoint).
        self.assertEqual([c[1] for c in self.kinesis.iterator_calls], ["TRIM_HORIZON", "TRIM_HORIZON"])
        # Segunda vuelta: sin nuevos GetShardIterator, usa NextShardIterator.
        self.assertEqual(len(self.kinesis.iterator_calls), 2)
        self.assertTrue(all(":n" in call for call in self.kinesis.get_calls[2:]))
        self.assertEqual(sorted(s for s, _ in self.persisted), ["shardId-000000000000", "shardId-000000000001"])
        state = consumer.shards["shardId-000000000001"]
        self.assertEqual((state.read, state.valid_inserted, state.invalid, state.checkpoint), (2, 1, 1, "21"))

    def test_failed_commit_resyncs_from_persisted_checkpoint(self):
        consumer, _ = self.consumer()
        self.checkpoints["shardId-000000000000"] = "10"
        self.persist_mock.side_effect = [psycopg.OperationalError("commit incierto")]
        with self.assertRaises(psycopg.OperationalError):
            consumer.run_once()
        state = consumer.shards["shardId-000000000000"]
        self.assertIsNone(state.iterator)          # la posicion en memoria no avanzo
        self.assertEqual(state.read, 0)
        self.persist_mock.side_effect = lambda conn, stream, shard, records, results, **kw: \
            cons.BatchOutcome(inserted=len(records), checkpoint=records[-1]["SequenceNumber"])
        consumer.run_once()
        # Reconstruido desde el checkpoint persistido ("10"), no desde memoria.
        self.assertEqual(self.kinesis.iterator_calls.count(("shardId-000000000000", "AFTER_SEQUENCE_NUMBER", "10")), 2)

    def test_expired_iterator_recovers_from_checkpoint(self):
        consumer, _ = self.consumer()
        consumer.run_once()
        state = consumer.shards["shardId-000000000000"]
        self.kinesis.expired.add(state.iterator)
        consumer.run_once()
        self.assertEqual(state.expired_iterators, 1)
        consumer.run_once()
        self.assertEqual(self.kinesis.iterator_calls[-1],
                         ("shardId-000000000000", "AFTER_SEQUENCE_NUMBER", "11"))

    def test_transient_errors_backoff_then_exhaust(self):
        consumer, sleeper = self.consumer()
        self.kinesis.failures = [client_error("InternalFailure")] * 10
        self.assertEqual(consumer.run(), cons.EXIT_TRANSIENT_EXHAUSTED)
        self.assertEqual(len(sleeper.delays), 3)   # CONSUMER_MAX_RETRIES=3
        for attempt, delay in enumerate(sleeper.delays, start=1):
            self.assertLessEqual(delay, 0.5 * 2 ** (attempt - 1))
        self.assertEqual(consumer.shards["shardId-000000000000"].retries, 4)

    def test_transient_error_recovers_and_resets_counter(self):
        consumer, _ = self.consumer(stop_after=4)
        self.kinesis.failures = [EndpointConnectionError(endpoint_url="http://x")] * 2
        self.assertEqual(consumer.run(), cons.EXIT_OK)
        self.assertEqual(consumer.failures, 0)
        self.assertEqual(len(self.persisted), 2)

    def test_throttling_backs_off_per_shard_without_exiting(self):
        clock = [0.0]
        sleeper = StopAfter(self.ref, 30)
        original = sleeper.__call__

        def advancing(delay):
            clock[0] += delay
            original(delay)
        consumer = cons.Consumer(self.config, self.kinesis, fake_connection, sleep=advancing,
                                 clock=lambda: clock[0], rng=random.Random(5))
        self.ref[0] = consumer
        # 12 limitaciones seguidas: mas que CONSUMER_MAX_RETRIES (3), sin salir.
        self.kinesis.failures = [client_error("ProvisionedThroughputExceededException")] * 12
        self.assertEqual(consumer.run(), cons.EXIT_OK)
        shard0, shard1 = consumer.shards.values()
        self.assertGreater(shard0.throttled + shard1.throttled, 0)
        self.assertEqual(shard0.throttled + shard1.throttled, 12)
        self.assertEqual((shard0.errors, shard1.errors, consumer.failures), (0, 0, 0))
        self.assertEqual((shard0.throttle_streak, shard1.throttle_streak), (0, 0))
        # Ambos shards terminan leidos y confirmados.
        self.assertEqual(sorted(self.checkpoints.values()), ["11", "21"])
        self.assertTrue(cons.is_throttling(client_error("ProvisionedThroughputExceededException")))
        self.assertFalse(cons.is_throttling(client_error("InternalFailure")))

    def test_permanent_error_stops_without_retry(self):
        consumer, sleeper = self.consumer()
        self.kinesis.failures = [client_error("ResourceNotFoundException")]
        self.assertEqual(consumer.run(), cons.EXIT_PERMANENT)
        self.assertEqual(sleeper.delays, [])

    def test_graceful_stop(self):
        consumer, sleeper = self.consumer(stop_after=1)
        self.assertEqual(consumer.run(), cons.EXIT_OK)
        self.assertEqual(sleeper.delays, [self.config.poll_interval])   # sin atraso: pausa normal

    def test_second_instance_waits_for_lock(self):
        def busy_connection():
            conn = fake_connection()
            conn.cursor.return_value.__enter__.return_value.fetchone.return_value = (False,)
            return conn
        consumer = cons.Consumer(self.config, self.kinesis, busy_connection,
                                 sleep=StopAfter(self.ref, 99), rng=random.Random(1))
        self.ref[0] = consumer
        self.assertEqual(consumer.run(), cons.EXIT_TRANSIENT_EXHAUSTED)
        self.assertEqual(self.kinesis.get_calls, [])

    def test_logs_contain_no_payload(self):
        consumer, _ = self.consumer()
        consumer.run_once()
        logged = json.dumps([c.kwargs for c in cons.log_event.call_args_list], default=str)
        self.assertNotIn("user_1", logged)
        self.assertNotIn(event(1)["transaction_id"], logged)


class TestRefreshService(unittest.TestCase):

    def config(self):
        return refresh.load_config({"MV_REFRESH_DB_HOST": "postgres", "MV_REFRESH_DB_PORT": "5432",
                                    "POSTGRES_DB": "lakehouse", "MV_REFRESH_DB_USER": "mv_refresh_app",
                                    "MV_REFRESH_DB_PASSWORD": "x", "MV_REFRESH_MAX_CONSECUTIVE_FAILURES": "3"})

    def run_service(self, error):
        delays = []
        service = refresh.RefreshService(self.config(), mock.Mock(side_effect=error), sleep=delays.append)
        with mock.patch.object(refresh, "log_event"):
            return service.run(), delays

    def test_transient_failures_exhaust(self):
        code, delays = self.run_service(psycopg.OperationalError("sin conexion"))
        self.assertEqual((code, len(delays)), (refresh.EXIT_TRANSIENT_EXHAUSTED, 2))

    def test_permanent_failure_stops(self):
        code, delays = self.run_service(psycopg.errors.InsufficientPrivilege())
        self.assertEqual((code, delays), (refresh.EXIT_PERMANENT, []))


# ============================================================
# INTEGRACION CON POSTGRESQL 16 EFIMERO
# ============================================================

PG_PORT = os.getenv("CAPSTONE_TEST_PG_PORT")
PG_ENABLED = os.getenv("CAPSTONE_TEST_PG_EPHEMERAL") == "1" and PG_PORT is not None
# Nunca contra los laboratorios conocidos (5433-5435 y el puerto por defecto 5432).
PG_FORBIDDEN_PORTS = {"5432", "5433", "5434", "5435"}


def pg(user, password_var):
    return psycopg.connect(host="127.0.0.1", port=int(PG_PORT), dbname="lakehouse", user=user,
                           password=os.environ[password_var], autocommit=True, connect_timeout=5)


@unittest.skipUnless(PG_ENABLED, "PostgreSQL efimero no declarado (CAPSTONE_TEST_PG_EPHEMERAL=1)")
class TestPostgresIntegration(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        if PG_PORT in PG_FORBIDDEN_PORTS:
            raise unittest.SkipTest("Puerto de laboratorio: prueba de integracion rechazada")

    def setUp(self):
        self.stream = f"test-{uuid.uuid4()}"
        self.ingest = pg("ingestion_app", "CAPSTONE_TEST_INGESTION_PASSWORD")
        self.admin = pg("postgres", "CAPSTONE_TEST_PG_ADMIN_PASSWORD")
        self.addCleanup(self.ingest.close)
        self.addCleanup(self.admin.close)

    def persist(self, shard, records, **kw):
        results = [cons.classify_record(r) for r in records]
        return cons.persist_batch(self.ingest, self.stream, shard, records, results, **kw)

    def count(self, table, shard=None):
        sql = f"SELECT count(*) FROM analytics.{table} WHERE stream_name = %s"
        params = [self.stream]
        if shard:
            sql += " AND shard_id = %s"
            params.append(shard)
        return self.admin.execute(sql, params).fetchone()[0]

    def checkpoint(self, shard):
        return cons.get_last_checkpoint(self.ingest, shard, self.stream)

    def test_atomic_batch_with_rejected_and_duplicate(self):
        records = [kinesis_record(1, event(1)), kinesis_record(2, event(2)),
                   kinesis_record(3, event(1)),                       # duplicado por transaction_id
                   kinesis_record(4, b'{"transaction_id": 1}'),        # invalido
                   kinesis_record(5, b"\xff\xfe")]                     # UTF-8 invalido
        outcome = self.persist("shard-a", records)
        self.assertEqual((outcome.inserted, outcome.duplicates, outcome.rejected), (2, 1, 2))
        self.assertEqual(self.checkpoint("shard-a"), "5")
        rows = self.admin.execute(
            "SELECT sequence_number, rejection_reason, raw_payload FROM analytics.kinesis_rejected_events "
            "WHERE stream_name = %s ORDER BY sequence_number", [self.stream]).fetchall()
        self.assertEqual([(r[0], r[1]) for r in rows], [("4", "field_set_mismatch"), ("5", "malformed_utf8")])
        self.assertEqual(bytes(rows[1][2]), b"\xff\xfe")

    def test_rollback_does_not_advance_checkpoint(self):
        self.persist("shard-a", [kinesis_record(1, event(10))])
        with self.assertRaises(cons.SimulatedFailure):
            self.persist("shard-a", [kinesis_record(2, event(11)), kinesis_record(3, b"x")],
                         fail_before_checkpoint=True)
        self.assertEqual(self.checkpoint("shard-a"), "1")
        self.assertEqual(self.count("kinesis_events"), 1)
        self.assertEqual(self.count("kinesis_rejected_events"), 0)

    def test_replay_is_idempotent(self):
        first = [kinesis_record(1, event(20)), kinesis_record(2, b"bad"), kinesis_record(3, event(21))]
        self.persist("shard-a", first)
        again = self.persist("shard-a", first)
        self.assertEqual((again.replayed, again.inserted, again.rejected), (3, 0, 0))
        overlap = self.persist("shard-a", first[1:] + [kinesis_record(4, event(22)), kinesis_record(5, event(20))])
        self.assertEqual((overlap.replayed, overlap.inserted, overlap.duplicates), (2, 1, 1))
        self.assertEqual(self.checkpoint("shard-a"), "5")
        self.assertEqual(self.count("kinesis_events"), 3)
        self.assertEqual(self.count("kinesis_rejected_events"), 1)

    def test_checkpoint_is_per_shard_and_monotonic(self):
        self.persist("shard-a", [kinesis_record(100, event(30))])
        self.persist("shard-b", [kinesis_record(7, event(31))])
        self.persist("shard-a", [kinesis_record(50, event(32))])   # secuencia anterior: relectura
        self.assertEqual((self.checkpoint("shard-a"), self.checkpoint("shard-b")), ("100", "7"))

    def test_non_canonical_event_keeps_view_refreshable(self):
        tid = uuid.uuid4()
        raw = event(40, transaction_id="urn:uuid:" + str(tid).upper(), timestamp="2026-12-08 12:00:00.5+00:00")
        self.persist("shard-a", [kinesis_record(1, raw)])
        with pg("mv_refresh_app", "CAPSTONE_TEST_REFRESH_PASSWORD") as conn:
            result = refresh.refresh_once(conn)
        self.assertEqual(result["status"], "OK")
        row = self.admin.execute("SELECT transaction_id, event_time FROM analytics.mv_transactions "
                                 "WHERE stream_name = %s", [self.stream]).fetchone()
        self.assertEqual(row[0], tid)
        self.assertEqual(row[1], datetime(2026, 12, 8, 12, 0, 0, 500000, tzinfo=timezone.utc))

    def test_consumer_loop_against_database(self):
        kinesis = FakeKinesis({"shardId-0": [kinesis_record(1, event(50)), kinesis_record(2, b"no")],
                               "shardId-1": [kinesis_record(3, event(51))]})
        config = cons.load_config({**HOST_ENV, "KINESIS_STREAM_NAME": self.stream, "INGESTION_DB_PORT": PG_PORT,
                                   "INGESTION_DB_PASSWORD": os.environ["CAPSTONE_TEST_INGESTION_PASSWORD"]})
        with mock.patch.object(cons, "log_event"):
            consumer = cons.Consumer(config, kinesis, lambda: cons.create_postgres_connection(config))
            consumer.run_once()
            consumer.run_once()
            consumer._drop_connection()
        self.assertEqual((self.checkpoint("shardId-0"), self.checkpoint("shardId-1")), ("2", "3"))
        self.assertEqual((self.count("kinesis_events"), self.count("kinesis_rejected_events")), (2, 1))

    def test_single_instance_lock(self):
        config = cons.load_config({**HOST_ENV, "KINESIS_STREAM_NAME": self.stream, "INGESTION_DB_PORT": PG_PORT,
                                   "INGESTION_DB_PASSWORD": os.environ["CAPSTONE_TEST_INGESTION_PASSWORD"]})
        kinesis = FakeKinesis({"shardId-0": []})
        with mock.patch.object(cons, "log_event"):
            first = cons.Consumer(config, kinesis, lambda: cons.create_postgres_connection(config))
            first.run_once()
            second = cons.Consumer(config, kinesis, lambda: cons.create_postgres_connection(config))
            with self.assertRaises(cons.LockBusy):
                second.run_once()
            second._drop_connection()
            first._drop_connection()

    def test_refresh_logs_ok_failed_and_skips_concurrent(self):
        self.persist("shard-a", [kinesis_record(1, event(60))])
        with pg("mv_refresh_app", "CAPSTONE_TEST_REFRESH_PASSWORD") as conn:
            ok = refresh.refresh_once(conn)
            self.assertEqual(ok["status"], "OK")
            self.assertGreaterEqual(ok["row_count"], 1)
            self.assertIsNotNone(ok["max_arrival_timestamp"])
            before = self.admin.execute("SELECT count(*) FROM analytics.mv_refresh_log WHERE status='OK'").fetchone()[0]
            started = datetime.now(timezone.utc)
            # Fallo despues del REFRESH: revierte todo y se registra FAILED (nunca OK).
            with self.assertRaises(RuntimeError):
                refresh.refresh_once(conn, fail_after_refresh=True)
            self.assertTrue(refresh.record_failure(conn, started, RuntimeError("x")))
            after = self.admin.execute("SELECT count(*) FROM analytics.mv_refresh_log WHERE status='OK'").fetchone()[0]
            self.assertEqual(before, after)
            last = self.admin.execute("SELECT status, error_class, row_count FROM analytics.mv_refresh_log "
                                      "ORDER BY refresh_id DESC LIMIT 1").fetchone()
            self.assertEqual(last, ("FAILED", "RuntimeError", None))
            # Otro refresco en curso (candado tomado en otra sesion): se omite.
            with pg("mv_refresh_app", "CAPSTONE_TEST_REFRESH_PASSWORD") as other:
                with other.transaction():
                    other.execute("SELECT pg_advisory_xact_lock(%s)", (refresh.REFRESH_LOCK_KEY,))
                    self.assertEqual(refresh.refresh_once(conn)["status"], "SKIPPED")

    def test_effective_privileges(self):
        allowed_ingest = (
            "SELECT last_sequence_number FROM analytics.kinesis_checkpoints LIMIT 1",
        )
        denied_ingest = (
            "SELECT payload FROM analytics.kinesis_events LIMIT 1",
            "DELETE FROM analytics.kinesis_events WHERE false",
            "UPDATE analytics.kinesis_events SET payload = payload WHERE false",
            "SELECT raw_payload FROM analytics.kinesis_rejected_events LIMIT 1",
            "INSERT INTO analytics.mv_refresh_log (started_at, finished_at, status, row_count) "
            "VALUES (now(), now(), 'OK', 0)",
            "REFRESH MATERIALIZED VIEW CONCURRENTLY analytics.mv_transactions",
            "SELECT * FROM analytics.mv_refresh_log",
        )
        for sql in allowed_ingest:
            self.ingest.execute(sql)
        for sql in denied_ingest:
            with self.subTest(user="ingestion_app", sql=sql[:40]):
                with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                    self.ingest.execute(sql)
        with pg("mv_refresh_app", "CAPSTONE_TEST_REFRESH_PASSWORD") as conn:
            for sql in ("SELECT * FROM analytics.mv_refresh_log", "DELETE FROM analytics.mv_refresh_log",
                        "UPDATE analytics.mv_refresh_log SET status = 'OK'",
                        "INSERT INTO analytics.kinesis_events SELECT * FROM analytics.kinesis_events WHERE false",
                        "SET ROLE mv_refresh_owner"):
                with self.subTest(user="mv_refresh_app", sql=sql[:40]):
                    with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                        conn.execute(sql)
        with pg("postgres", "CAPSTONE_TEST_PG_ADMIN_PASSWORD") as admin:
            admin.execute("SET ROLE analytics_reader")
            admin.execute("SELECT count(*) FROM analytics.mv_refresh_log")
            with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                admin.execute("INSERT INTO analytics.mv_refresh_log (started_at, finished_at, status, row_count) "
                              "VALUES (now(), now(), 'OK', 0)")


if __name__ == "__main__":
    unittest.main()
