# Contrato compartido Python: los casos y resultados esperados provienen de
# tests/fixtures/contract_cases.jsonl, la misma fuente que usa la prueba JUnit
# de EventContract (flink-app). Ejecutar sin red:
#   .venv\Scripts\python.exe -B -m unittest tests.test_event_contract -v

import base64
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common import event_contract as contract  # noqa: E402

FIXTURE = ROOT / "tests" / "fixtures" / "contract_cases.jsonl"


def load_cases():
    with FIXTURE.open(encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


def payload_of(case):
    if "payload_b64" in case:
        return base64.b64decode(case["payload_b64"])
    return case["payload"].encode("utf-8")


class SharedFixtureTest(unittest.TestCase):

    def test_fixture_covers_valid_and_seven_producer_invalid_kinds(self):
        cases = load_cases()
        self.assertTrue(any(c["expected_valid"] for c in cases))
        producer_invalid = [c for c in cases if c["id"].startswith("producer_invalid_")]
        self.assertEqual(7, len(producer_invalid))
        self.assertEqual(len(cases), len({c["id"] for c in cases}), "ids repetidos")

    def test_every_case_matches_expected_result(self):
        for case in load_cases():
            with self.subTest(case=case["id"]):
                result = contract.parse_payload(payload_of(case))
                self.assertEqual(case["expected_valid"], result.valid)
                self.assertEqual(case["expected_reason"], result.reason)
                if case["expected_valid"]:
                    self.assertEqual(case["expected_transaction_id"], result.transaction_id)
                    self.assertEqual(case["expected_event_time_ms"], result.event_time_ms)

    def test_text_and_bytes_inputs_agree(self):
        for case in load_cases():
            if "payload" in case:
                with self.subTest(case=case["id"]):
                    self.assertEqual(contract.parse_payload(case["payload"]).reason,
                                     contract.parse_payload(case["payload"].encode("utf-8")).reason)


class ContractRulesTest(unittest.TestCase):

    def test_reason_order_matches_java(self):
        # Varias reglas incumplidas: gana la primera en el orden de Java.
        event = {"transaction_id": "x", "user_id": "", "event_type": "CHARGEBACK",
                 "amount": -1, "currency": "USD", "timestamp": "bad"}
        self.assertEqual(contract.INVALID_TEXT_FIELD, contract.check_event(event).reason)
        event["user_id"] = "u"
        self.assertEqual(contract.UNKNOWN_EVENT_TYPE, contract.check_event(event).reason)

    def test_canonical_uuid(self):
        self.assertEqual("11111111-2222-3333-4444-555555555555",
                         contract.canonical_uuid("{11111111222233334444555555555555}"))
        self.assertIsNone(contract.canonical_uuid("not-a-uuid"))


if __name__ == "__main__":
    unittest.main()
