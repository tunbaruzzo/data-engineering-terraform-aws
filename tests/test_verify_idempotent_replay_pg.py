# ============================================================
# INTEGRACION - scripts/verify_idempotent_replay.py
# ============================================================
#
# PostgreSQL 16 EFIMERO inicializado con los mismos scripts que
# docker-compose.yml monta en /docker-entrypoint-initdb.d:
#   01 sql/preentrega06.sql
#   02 sql/migrations/001_capstone_pipeline.sql
#   03 sql/migrations/002_duckdb_refresh_freshness.sql
#   99 sql/postgres/99_set_passwords.sh
# Roles y permisos reales (ingestion_app y administrador); Kinesis con un
# stub que solo resuelve AT_SEQUENCE_NUMBER. Cada prueba usa un stream_name
# unico: no se borra ni trunca nada.
#
# Se activan solo con:
#   CAPSTONE_TEST_PG_EPHEMERAL=1  CAPSTONE_TEST_PG_PORT=<puerto loopback>
#   CAPSTONE_TEST_PG_ADMIN_PASSWORD, CAPSTONE_TEST_INGESTION_PASSWORD
# Nunca contra los puertos de los laboratorios (5432-5437).
#
# Uso: .venv\Scripts\python.exe -B -m pytest -q tests\test_verify_idempotent_replay_pg.py

import json
import os
import sys
import tempfile
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "ingest-consumer"))
sys.path.insert(0, str(ROOT / "scripts"))

import psycopg  # noqa: E402
from botocore.exceptions import ClientError  # noqa: E402

import consumer_kinesis_postgres as cons  # noqa: E402
import verify_idempotent_replay as replay  # noqa: E402

PG_PORT = os.getenv("CAPSTONE_TEST_PG_PORT")
PG_ENABLED = os.getenv("CAPSTONE_TEST_PG_EPHEMERAL") == "1" and PG_PORT is not None
PG_FORBIDDEN_PORTS = {"5432", "5433", "5434", "5435", "5436", "5437"}
ADMIN_USER = "postgres"
T0 = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
S0, S1 = "shardId-000000000000", "shardId-000000000001"


def no_sleep(_seconds):
    return None


class StubKinesis:
    """Solo AT_SEQUENCE_NUMBER + GetRecords; fallos programados por shard."""

    def __init__(self, shards, fail_shard=None):
        self.shards = shards
        self.fail_shard = fail_shard

    def get_shard_iterator(self, StreamName, ShardId, ShardIteratorType, StartingSequenceNumber):
        assert ShardIteratorType == "AT_SEQUENCE_NUMBER"
        pos = next(i for i, r in enumerate(self.shards[ShardId])
                   if r["SequenceNumber"] == StartingSequenceNumber)
        return {"ShardIterator": f"{ShardId}|{pos}"}

    def get_records(self, ShardIterator, Limit):
        shard, pos = ShardIterator.split("|")
        if shard == self.fail_shard:
            raise ClientError({"Error": {"Code": "AccessDeniedException", "Message": "x"}}, "GetRecords")
        pos = int(pos)
        return {"Records": self.shards[shard][pos:pos + Limit],
                "NextShardIterator": f"{shard}|{pos + Limit}", "MillisBehindLatest": 0}


@unittest.skipUnless(PG_ENABLED, "PostgreSQL efimero no declarado (CAPSTONE_TEST_PG_EPHEMERAL=1)")
class ReplayIntegrationTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        if PG_PORT in PG_FORBIDDEN_PORTS:
            raise unittest.SkipTest("Puerto de laboratorio: prueba de integracion rechazada")

    # ---------- conexiones reales ----------

    def config(self, dbname="lakehouse"):
        return SimpleNamespace(db_host="127.0.0.1", db_port=int(PG_PORT), db_name=dbname,
                               db_user="ingestion_app")

    def ingest_conn(self):
        conn = psycopg.connect(host="127.0.0.1", port=int(PG_PORT), dbname="lakehouse",
                               user="ingestion_app",
                               password=os.environ["CAPSTONE_TEST_INGESTION_PASSWORD"],
                               autocommit=True, connect_timeout=5)
        self.addCleanup(conn.close)
        return conn

    def audit_conn(self, dbname="lakehouse"):
        env = {"POSTGRES_ADMIN_USER": ADMIN_USER,
               "POSTGRES_ADMIN_PASSWORD": os.environ["CAPSTONE_TEST_PG_ADMIN_PASSWORD"]}
        conn = replay.create_audit_connection(self.config(dbname), env=env)
        self.addCleanup(conn.close)
        return conn

    # ---------- datos de prueba ----------

    def event(self, n):
        return {"transaction_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"{self.stream}-{n}")),
                "user_id": f"user_{n % 5}", "event_type": "PURCHASE" if n % 3 else "REFUND",
                "amount": 100.25 + n, "currency": "ARS",
                "timestamp": (T0 + timedelta(seconds=n)).isoformat()}

    @staticmethod
    def record(seq, data):
        raw = data if isinstance(data, bytes) else json.dumps(data).encode("utf-8")
        return {"SequenceNumber": str(seq), "Data": raw, "PartitionKey": "k",
                "ApproximateArrivalTimestamp": T0 + timedelta(seconds=seq)}

    def setUp(self):
        self.stream = f"replay-it-{uuid.uuid4()}"
        self.ingest = self.ingest_conn()
        self.audit = self.audit_conn()
        # s0: validos, duplicado y un rechazado como ULTIMO registro (checkpoint rechazado).
        # s1: rechazado, validos y un valido como ultimo registro (checkpoint valido).
        self.shards = {
            S0: [self.record(1, self.event(1)), self.record(2, self.event(2)),
                 self.record(3, self.event(1)), self.record(4, b'{"transaction_id": 1}')],
            S1: [self.record(1, b"\xff\xfe"), self.record(2, self.event(10)),
                 self.record(3, self.event(11))],
        }
        for shard, records in self.shards.items():
            cons.persist_batch(self.ingest, self.stream, shard, records,
                               [cons.classify_record(r) for r in records])

    def snapshot(self):
        counts = {s: replay.count_rows(self.audit, self.stream, s) for s in self.shards}
        checkpoints = {s: cons.get_last_checkpoint(self.ingest, s, self.stream) for s in self.shards}
        return counts, checkpoints

    def run_replay(self, kinesis=None, conn=None):
        with tempfile.TemporaryDirectory() as tmp:
            reports = replay.run(conn or self.ingest, self.audit, kinesis or StubKinesis(self.shards),
                                 self.stream, [S0, S1], tmp, sleep=no_sleep)
            backups = list(Path(tmp).glob("replay-checkpoints-backup-*.json"))
            return reports, backups

    # ---------- pruebas ----------

    def test_full_replay_both_shards_is_idempotent(self):
        before = self.snapshot()
        self.assertEqual(before, ({S0: (2, 1), S1: (2, 1)}, {S0: "4", S1: "3"}))
        reports, backups = self.run_replay()
        self.assertEqual(len(backups), 1)
        self.assertEqual([r["shard_id"] for r in reports], [S0, S1])
        self.assertTrue(reports[0]["kind"].startswith("rechazado"))
        self.assertEqual(reports[1]["kind"], "valido")
        for r in reports:
            self.assertEqual((r["inserted"], r["rejected_new"], r["replayed"]), (0, 0, 1))
            self.assertTrue(r["checkpoint_unchanged"])
        self.assertEqual(self.snapshot(), before)

    def test_ingestion_app_still_cannot_read_business_tables(self):
        with self.assertRaises(psycopg.errors.InsufficientPrivilege):
            self.ingest.execute("SELECT count(*) FROM analytics.kinesis_rejected_events")
        with self.assertRaises(psycopg.errors.InsufficientPrivilege):
            self.ingest.execute("SELECT * FROM analytics.kinesis_events")

    def test_audit_connection_is_read_only(self):
        self.assertEqual(replay.audit_fetchone(self.audit, "SHOW transaction_read_only")[0], "on")
        writes = [
            ("UPDATE analytics.kinesis_checkpoints SET last_sequence_number = '0' "
             "WHERE stream_name = %s", (self.stream,)),
            ("DELETE FROM analytics.kinesis_rejected_events WHERE stream_name = %s", (self.stream,)),
            ("INSERT INTO analytics.kinesis_checkpoints (stream_name, shard_id, last_sequence_number) "
             "VALUES (%s, 'x', '1')", (self.stream,)),
        ]
        before = self.snapshot()
        for sql, params in writes:
            with self.assertRaises(psycopg.errors.ReadOnlySqlTransaction):
                replay.audit_fetchone(self.audit, sql, params)
        self.assertEqual(self.snapshot(), before)   # sigue usable tras el error: hubo rollback

    def test_both_connections_target_the_same_database(self):
        self.assertEqual(replay.verify_same_database(self.ingest, self.audit, "ingestion_app"), "lakehouse")
        other = self.audit_conn(dbname="postgres")
        with self.assertRaises(replay.ReplayError):
            replay.verify_same_database(self.ingest, other, "ingestion_app")

    def test_concurrent_holder_of_the_consumer_lock_blocks_the_replay(self):
        holder = self.ingest_conn()
        key = cons.instance_lock_key(self.stream)
        self.assertTrue(holder.execute("SELECT pg_try_advisory_lock(%s)", (key,)).fetchone()[0])
        before = self.snapshot()
        with self.assertRaises(replay.ReplayError):
            self.run_replay()
        self.assertEqual(self.snapshot(), before)
        # Mientras el replay tiene el candado, el consumidor no podria tomarlo.
        holder.execute("SELECT pg_advisory_unlock(%s)", (key,))
        reports, _ = self.run_replay()
        self.assertEqual(len(reports), 2)

    def test_failure_on_second_shard_releases_lock_and_changes_nothing(self):
        before = self.snapshot()
        with self.assertRaises(ClientError):
            self.run_replay(kinesis=StubKinesis(self.shards, fail_shard=S1))
        self.assertEqual(self.snapshot(), before)
        other = self.ingest_conn()
        key = cons.instance_lock_key(self.stream)
        self.assertTrue(other.execute("SELECT pg_try_advisory_lock(%s)", (key,)).fetchone()[0])
        other.execute("SELECT pg_advisory_unlock(%s)", (key,))
        reports, _ = self.run_replay()      # recuperacion: el reintento completo es valido
        self.assertEqual(len(reports), 2)
        self.assertEqual(self.snapshot(), before)

    def test_audit_query_error_is_rolled_back(self):
        with self.assertRaises(psycopg.errors.UndefinedTable):
            replay.audit_fetchone(self.audit, "SELECT count(*) FROM analytics.no_existe")
        self.assertEqual(replay.count_rows(self.audit, self.stream, S0), (2, 1))


if __name__ == "__main__":
    unittest.main()
