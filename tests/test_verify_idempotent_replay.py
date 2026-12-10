# ============================================================
# PRUEBAS UNITARIAS - scripts/verify_idempotent_replay.py
# ============================================================
#
# Solo stubs: sin Kinesis, sin PostgreSQL y sin red. Cubren la
# localizacion con AT_SEQUENCE_NUMBER, el checkpoint rechazado, la
# exclusion con el consumidor continuo, el respaldo y la exigencia de
# validar todos los shards.
#
# Ejecucion: .venv\Scripts\python.exe -B -m pytest -q tests\test_verify_idempotent_replay.py

import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "ingest-consumer"))
sys.path.insert(0, str(ROOT / "scripts"))

import verify_idempotent_replay as replay  # noqa: E402
from botocore.exceptions import ClientError  # noqa: E402

STREAM = "data-engineering-local-stream"
SEQ = "49660000000000000000000000000000000000000000000000000001"


def client_error(code):
    return ClientError({"Error": {"Code": code, "Message": code}}, "GetRecords")


class FakeKinesis:
    def __init__(self, responses):
        self.responses = list(responses)
        self.iterator_calls = []
        self.records_calls = []

    def get_shard_iterator(self, **params):
        self.iterator_calls.append(params)
        return {"ShardIterator": "it-0"}

    def get_records(self, **params):
        self.records_calls.append(params)
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.result = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.conn.sql.append(sql)
        if "pg_try_advisory_lock" in sql:
            self.result = [(self.conn.lock_free,)]
        elif "pg_advisory_unlock" in sql:
            self.conn.unlocked = True
            self.result = [(True,)]
        elif "kinesis_checkpoints" in sql:
            self.result = self.conn.checkpoints
        else:
            self.result = [(0,)]

    def fetchone(self):
        return self.result[0]

    def fetchall(self):
        return self.result


class FakeConn:
    def __init__(self, lock_free=True):
        self.lock_free = lock_free
        self.unlocked = False
        self.sql = []
        self.checkpoints = [("shardId-000000000000", SEQ, datetime(2026, 12, 9, tzinfo=timezone.utc)),
                            ("shardId-000000000001", SEQ, datetime(2026, 12, 9, tzinfo=timezone.utc))]

    def cursor(self):
        return FakeCursor(self)


class FakeAudit:
    """Conexion de auditoria simulada: registra consultas y rollbacks."""

    def __init__(self, read_only="on", rows=None):
        self.read_only_value = read_only
        self.rows = list(rows or [])
        self.sql = []
        self.rollbacks = 0
        self.read_only = None

    def cursor(self):
        audit = self

        class Cursor:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def execute(self, sql, params=None):
                audit.sql.append(sql)
                self.last = sql

            def fetchone(self):
                if self.last == "SHOW transaction_read_only":
                    return (audit.read_only_value,)
                return audit.rows.pop(0) if audit.rows else (0,)
        return Cursor()

    def rollback(self):
        self.rollbacks += 1


def record(seq=SEQ):
    return {"SequenceNumber": seq, "Data": b"{}", "ApproximateArrivalTimestamp": datetime.now(timezone.utc)}


def no_sleep(_seconds):
    return None


class FetchRecordTest(unittest.TestCase):
    def test_uses_at_sequence_number_and_limit_one(self):
        kinesis = FakeKinesis([{"Records": [record()], "NextShardIterator": "it-1"}])
        found = replay.fetch_record_at(kinesis, STREAM, "shardId-000000000000", SEQ, sleep=no_sleep)
        self.assertEqual(found["SequenceNumber"], SEQ)
        self.assertEqual(kinesis.iterator_calls[0]["ShardIteratorType"], "AT_SEQUENCE_NUMBER")
        self.assertEqual(kinesis.iterator_calls[0]["StartingSequenceNumber"], SEQ)
        self.assertEqual(kinesis.records_calls[0]["Limit"], 1)

    def test_follows_empty_pages(self):
        kinesis = FakeKinesis([{"Records": [], "NextShardIterator": "it-1"},
                               {"Records": [record()], "NextShardIterator": "it-2"}])
        self.assertEqual(replay.fetch_record_at(kinesis, STREAM, "s0", SEQ, sleep=no_sleep)["SequenceNumber"], SEQ)
        self.assertEqual(kinesis.records_calls[1]["ShardIterator"], "it-1")

    def test_other_sequence_is_rejected(self):
        kinesis = FakeKinesis([{"Records": [record("999")], "NextShardIterator": "it-1"}])
        with self.assertRaises(replay.ReplayError):
            replay.fetch_record_at(kinesis, STREAM, "s0", SEQ, sleep=no_sleep)

    def test_gives_up_after_bounded_attempts(self):
        kinesis = FakeKinesis([{"Records": [], "NextShardIterator": "it"}] * 3)
        with self.assertRaises(replay.ReplayError):
            replay.fetch_record_at(kinesis, STREAM, "s0", SEQ, attempts=3, sleep=no_sleep)

    def test_transient_retried_permanent_raised(self):
        kinesis = FakeKinesis([client_error("ProvisionedThroughputExceededException"),
                               {"Records": [record()], "NextShardIterator": "it"}])
        self.assertEqual(replay.fetch_record_at(kinesis, STREAM, "s0", SEQ, sleep=no_sleep)["SequenceNumber"], SEQ)
        kinesis = FakeKinesis([client_error("AccessDeniedException")])
        with self.assertRaises(ClientError):
            replay.fetch_record_at(kinesis, STREAM, "s0", SEQ, sleep=no_sleep)


class ReplayShardTest(unittest.TestCase):
    def setUp(self):
        patches = {
            "get_last_checkpoint": mock.patch.object(replay.consumer, "get_last_checkpoint", return_value=SEQ),
            "persist_batch": mock.patch.object(replay.consumer, "persist_batch",
                                               return_value=replay.consumer.BatchOutcome(replayed=1)),
            "classify_record": mock.patch.object(replay.consumer, "classify_record",
                                                 return_value=SimpleNamespace(valid=True, reason=None)),
            "count_rows": mock.patch.object(replay, "count_rows", return_value=(10, 2)),
            "rejected_exists": mock.patch.object(replay, "rejected_exists", return_value=True),
            "fetch_record_at": mock.patch.object(replay, "fetch_record_at", return_value=record()),
        }
        self.mocks = {name: p.start() for name, p in patches.items()}
        for p in patches.values():
            self.addCleanup(p.stop)

    def test_valid_checkpoint_replay_is_idempotent(self):
        report = replay.replay_shard(FakeConn(), FakeAudit(), None, STREAM, "s0")
        self.assertEqual((report["kind"], report["inserted"], report["replayed"]), ("valido", 0, 1))
        self.assertTrue(report["checkpoint_unchanged"])
        self.mocks["rejected_exists"].assert_not_called()

    def test_rejected_checkpoint_is_handled_explicitly(self):
        self.mocks["classify_record"].return_value = SimpleNamespace(valid=False, reason="negative_amount")
        report = replay.replay_shard(FakeConn(), FakeAudit(), None, STREAM, "s0")
        self.assertEqual(report["kind"], "rechazado (negative_amount)")
        self.assertEqual((report["rejected_before"], report["rejected_after"]), (2, 2))
        self.mocks["rejected_exists"].assert_called_once()

    def test_rejected_checkpoint_missing_from_table_fails(self):
        self.mocks["classify_record"].return_value = SimpleNamespace(valid=False, reason="negative_amount")
        self.mocks["rejected_exists"].return_value = False
        with self.assertRaises(replay.ReplayError):
            replay.replay_shard(FakeConn(), FakeAudit(), None, STREAM, "s0")
        self.mocks["persist_batch"].assert_not_called()

    def test_new_rows_fail(self):
        self.mocks["persist_batch"].return_value = replay.consumer.BatchOutcome(inserted=1)
        self.mocks["count_rows"].side_effect = [(10, 2), (11, 2)]
        with self.assertRaises(replay.ReplayError):
            replay.replay_shard(FakeConn(), FakeAudit(), None, STREAM, "s0")

    def test_missing_checkpoint_is_not_skipped(self):
        self.mocks["get_last_checkpoint"].return_value = None
        with self.assertRaises(replay.ReplayError):
            replay.replay_shard(FakeConn(), FakeAudit(), None, STREAM, "s0")


class RunTest(unittest.TestCase):
    def test_busy_lock_aborts_before_backup_or_replay(self):
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(replay, "replay_shard") as replay_shard:
            conn = FakeConn(lock_free=False)
            with self.assertRaises(replay.ReplayError):
                replay.run(conn, FakeAudit(), None, STREAM, ["s0", "s1"], tmp)
            replay_shard.assert_not_called()
            self.assertEqual(list(Path(tmp).iterdir()), [])
            self.assertFalse(conn.unlocked)

    def test_backup_then_all_shards_and_lock_released_on_failure(self):
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(replay, "replay_shard",
                                  side_effect=[{"shard_id": "s0"}, replay.ReplayError("x")]) as replay_shard:
            conn = FakeConn()
            with self.assertRaises(replay.ReplayError):
                replay.run(conn, FakeAudit(), None, STREAM, ["s0", "s1"], tmp)
            self.assertEqual(replay_shard.call_count, 2)
            self.assertTrue(conn.unlocked)
            backups = list(Path(tmp).glob("replay-checkpoints-backup-*.json"))
            self.assertEqual(len(backups), 1)
            data = json.loads(backups[0].read_text(encoding="utf-8"))
            self.assertEqual([c["shard_id"] for c in data["checkpoints"]],
                             ["shardId-000000000000", "shardId-000000000001"])

    def test_requires_two_shards(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(replay.ReplayError):
                replay.run(FakeConn(), FakeAudit(), None, STREAM, ["s0"], tmp)

    def test_backup_never_overwrites(self):
        with tempfile.TemporaryDirectory() as tmp:
            now = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
            replay.backup_checkpoints(FakeConn(), STREAM, tmp, now=now)
            with self.assertRaises(FileExistsError):
                replay.backup_checkpoints(FakeConn(), STREAM, tmp, now=now)


class AuditConnectionTest(unittest.TestCase):
    CONFIG = SimpleNamespace(db_host="127.0.0.1", db_port=5999, db_name="lakehouse", db_user="ingestion_app")

    def test_missing_credentials_are_refused(self):
        with self.assertRaises(replay.ReplayError):
            replay.create_audit_connection(self.CONFIG, env={}, connect=mock.Mock())

    def test_consumer_role_is_refused(self):
        env = {"POSTGRES_ADMIN_USER": "ingestion_app", "POSTGRES_ADMIN_PASSWORD": "x"}
        connect = mock.Mock()
        with self.assertRaises(replay.ReplayError):
            replay.create_audit_connection(self.CONFIG, env=env, connect=connect)
        connect.assert_not_called()

    def test_same_target_and_read_only_options(self):
        env = {"POSTGRES_ADMIN_USER": "postgres", "POSTGRES_ADMIN_PASSWORD": "x"}
        connect = mock.Mock(return_value=SimpleNamespace())
        conn = replay.create_audit_connection(self.CONFIG, env=env, connect=connect)
        kwargs = connect.call_args.kwargs
        self.assertEqual((kwargs["host"], kwargs["port"], kwargs["dbname"]), ("127.0.0.1", 5999, "lakehouse"))
        self.assertIn("default_transaction_read_only=on", kwargs["options"])
        self.assertFalse(kwargs["autocommit"])
        self.assertTrue(conn.read_only)

    def test_fetch_requires_read_only_and_always_rolls_back(self):
        audit = FakeAudit(rows=[(7,)])
        self.assertEqual(replay.audit_fetchone(audit, "SELECT 7"), (7,))
        self.assertEqual(audit.rollbacks, 1)
        audit = FakeAudit(read_only="off")
        with self.assertRaises(replay.ReplayError):
            replay.audit_fetchone(audit, "SELECT 1")
        self.assertNotIn("SELECT 1", audit.sql)
        self.assertEqual(audit.rollbacks, 1)

    def test_identity_mismatch_is_refused(self):
        conn = mock.MagicMock()
        conn.cursor.return_value.__enter__.return_value.fetchone.return_value = (
            "lakehouse", 5432, "t0", "ingestion_app")
        same = FakeAudit(rows=[("lakehouse", 5432, "t0", "postgres")])
        self.assertEqual(replay.verify_same_database(conn, same, "ingestion_app"), "lakehouse")
        other = FakeAudit(rows=[("postgres", 5432, "t0", "postgres")])
        with self.assertRaises(replay.ReplayError):
            replay.verify_same_database(conn, other, "ingestion_app")
        same_role = FakeAudit(rows=[("lakehouse", 5432, "t0", "ingestion_app")])
        with self.assertRaises(replay.ReplayError):
            replay.verify_same_database(conn, same_role, "ingestion_app")


class MainTest(unittest.TestCase):
    def test_backup_dir_inside_repository_is_refused(self):
        with mock.patch.object(replay.consumer, "load_config") as load_config:
            self.assertEqual(replay.main(["--backup-dir", str(ROOT / "tests")]), 1)
            load_config.assert_not_called()


if __name__ == "__main__":
    unittest.main()
