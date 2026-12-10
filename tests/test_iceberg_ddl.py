"""Coherencia entre los DDL Iceberg documentales y los esquemas Java.

Sin red ni Spark: compara columnas, tipos, nulabilidad y particion
de sql/iceberg/*.sql con las definiciones Types.NestedField del job.
"""

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
JAVA = ROOT / "flink-app" / "src" / "main" / "java" / "com" / "dataengineering"
SQL = ROOT / "sql" / "iceberg"

JAVA_TO_SQL = {
    "StringType.get()": "STRING",
    "TimestampType.withoutZone()": "TIMESTAMP_NTZ",
    "LongType.get()": "BIGINT",
    "DoubleType.get()": "DOUBLE",
}

FIELD = re.compile(
    r"NestedField\.(required|optional)\(\s*\d+\s*,\s*\"(\w+)\"\s*,\s*Types\.(\w+\.\w+\(\))"
)
COLUMN = re.compile(r"^\s*(\w+)\s+(STRING|TIMESTAMP_NTZ|BIGINT|DOUBLE)(\s+NOT NULL)?\s*,?\s*$")


def java_fields(source, method):
    body = source.split(method, 1)[1].split("}", 1)[0]
    return [
        (name, JAVA_TO_SQL[jtype], kind == "required")
        for kind, name, jtype in FIELD.findall(body)
    ]


def sql_tables(text):
    tables = {}
    for match in re.finditer(
        r"CREATE TABLE IF NOT EXISTS (\w+) \((.*?)\n\)\s*USING iceberg\s*PARTITIONED BY \(\s*(\w+\(\w+\))\s*\)",
        text,
        re.S,
    ):
        name, body, partition = match.groups()
        columns = []
        for line in body.splitlines():
            col = COLUMN.match(line)
            if col:
                columns.append((col.group(1), col.group(2), bool(col.group(3))))
        tables[name] = (columns, partition)
    return tables


class TestIcebergDdl(unittest.TestCase):

    def test_transaction_metrics_matches_java(self):
        source = (JAVA / "LakehouseJob.java").read_text(encoding="utf-8")
        expected = java_fields(source, "Schema metricsSchema()")
        self.assertEqual(len(expected), 6)
        tables = sql_tables((SQL / "01_transaction_metrics.sql").read_text(encoding="utf-8"))
        columns, partition = tables["transaction_metrics"]
        self.assertEqual(columns, expected)
        self.assertIn('.day("window_start")', source)
        self.assertEqual(partition, "day(window_start)")

    def test_quarantine_tables_match_java(self):
        source = (JAVA / "Quarantine.java").read_text(encoding="utf-8")
        expected = java_fields(source, "Schema schema()")
        self.assertEqual(len(expected), 8)
        self.assertIn('.day("processed_at")', source)
        tables = sql_tables((SQL / "02_quarantine_tables.sql").read_text(encoding="utf-8"))
        self.assertEqual(set(tables), {"late_events", "invalid_events"})
        for name, (columns, partition) in tables.items():
            with self.subTest(table=name):
                self.assertEqual(columns, expected)
                self.assertEqual(partition, "day(processed_at)")

    def test_default_quarantine_names_match_job_settings(self):
        source = (JAVA / "JobSettings.java").read_text(encoding="utf-8")
        self.assertIn('"FLINK_LATE_TABLE", "late_events"', source)
        self.assertIn('"FLINK_INVALID_TABLE", "invalid_events"', source)


if __name__ == "__main__":
    unittest.main()
