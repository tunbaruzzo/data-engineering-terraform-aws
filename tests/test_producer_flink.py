
# ============================================================
# TESTS DEL PRODUCTOR FLINK
# PRE-ENTREGA 05 - DATA ENGINEERING
# ============================================================

import json
import sys
import unittest

from datetime import datetime
from pathlib import Path


# Permitir importar el productor desde producer/.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "producer"))

from producer_flink import generate_event, validate_event


class TestProducerFlink(unittest.TestCase):

    def setUp(self):
        self.event = generate_event()

    def test_required_fields(self):
        expected = {
            "transaction_id",
            "user_id",
            "event_type",
            "amount",
            "currency",
            "timestamp"
        }

        self.assertEqual(
            set(self.event.keys()),
            expected
        )

    def test_field_types(self):
        self.assertIsInstance(
            self.event["transaction_id"], str
        )
        self.assertIsInstance(
            self.event["user_id"], str
        )
        self.assertIsInstance(
            self.event["event_type"], str
        )
        self.assertIsInstance(
            self.event["amount"], (int, float)
        )
        self.assertIsInstance(
            self.event["currency"], str
        )
        self.assertIsInstance(
            self.event["timestamp"], str
        )

    def test_business_values(self):
        self.assertIn(
            self.event["event_type"],
            {"compra", "pago", "devolucion"}
        )

        self.assertGreaterEqual(
            self.event["amount"], 100
        )

        self.assertLessEqual(
            self.event["amount"], 50000
        )

        self.assertEqual(
            self.event["currency"], "ARS"
        )

    def test_timestamp_utc(self):
        timestamp = datetime.fromisoformat(
            self.event["timestamp"]
        )

        self.assertIsNotNone(timestamp.tzinfo)
        self.assertEqual(
            timestamp.utcoffset().total_seconds(),
            0
        )

    def test_json_serialization(self):
        encoded = json.dumps(self.event)
        decoded = json.loads(encoded)

        self.assertEqual(decoded, self.event)


    # ========================================================
    # TESTS DE VALIDACION - EVENTOS VALIDOS E INVALIDOS
    # ========================================================

    def test_validate_valid_event(self):
        self.assertTrue(validate_event(self.event))

    def test_validate_missing_field(self):
        event = self.event.copy()
        del event["transaction_id"]

        self.assertFalse(validate_event(event))

    def test_validate_invalid_amount(self):
        for amount in [-100, 0, 60000, "1500", True]:
            with self.subTest(amount=amount):
                event = self.event.copy()
                event["amount"] = amount

                self.assertFalse(validate_event(event))

    def test_validate_invalid_timestamp(self):
        for timestamp in [
            "fecha-invalida",
            "2026-11-20T12:00:00",
            "2026-11-20T12:00:00-03:00"
        ]:
            with self.subTest(timestamp=timestamp):
                event = self.event.copy()
                event["timestamp"] = timestamp

                self.assertFalse(validate_event(event))

    def test_validate_invalid_event_type(self):
        event = self.event.copy()
        event["event_type"] = "tipo-desconocido"

        self.assertFalse(validate_event(event))


# ============================================================
# PUBLICACION RETIRADA (SIN RED)
# ============================================================

class TestPublicationDisabled(unittest.TestCase):

    def test_main_rejects_publication_without_aws_client(self):
        import producer_flink
        from unittest import mock

        # Cualquier intento de crear un cliente o sesion AWS
        # hace fallar la prueba: no debe existir acceso a red.
        def forbidden(*args, **kwargs):
            raise AssertionError("intento de crear un cliente AWS")

        boto3_stub = mock.MagicMock()
        boto3_stub.Session.side_effect = forbidden
        boto3_stub.client.side_effect = forbidden

        with mock.patch.dict(sys.modules, {"boto3": boto3_stub}):
            with self.assertRaises(SystemExit) as raised:
                producer_flink.main()

        self.assertEqual(
            str(raised.exception.code),
            producer_flink.PUBLICATION_DISABLED_MESSAGE
        )
        boto3_stub.Session.assert_not_called()
        boto3_stub.client.assert_not_called()

    def test_module_has_no_aws_publication_constants(self):
        import producer_flink

        for name in (
            "boto3", "AWS_PROFILE", "AWS_REGION", "STREAM_NAME"
        ):
            with self.subTest(name=name):
                self.assertFalse(hasattr(producer_flink, name))


if __name__ == "__main__":
    unittest.main()
