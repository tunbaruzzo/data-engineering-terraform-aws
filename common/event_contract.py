# ============================================================
# CONTRATO DE EVENTOS DEL CAPSTONE (PYTHON)
# ============================================================
# Misma validacion de negocio que flink-app/.../EventContract.java:
# mismas reglas, mismo orden de comprobacion y mismos motivos de rechazo.
# Lo usan el consumidor PostgreSQL y el productor consolidado; la fuente de
# verdad compartida de casos esperados es tests/fixtures/contract_cases.jsonl,
# que tambien lee la prueba JUnit.
#
# Equivale a producer_flink.validate_event (contrato historico) mas el formato
# UUID de transaction_id, con dos ajustes para coincidir con Java:
#   - timestamp: solo ISO 8601 extendido (YYYY-MM-DD[T ]HH:MM[:SS[.f]] con
#     offset Z o +-HH:MM[:SS]); datetime.fromisoformat acepta ademas formatos
#     basicos, "+0000" o fraccion con coma, que Java rechaza.
#   - transaction_id: 32 digitos hexadecimales tras quitar urn:/uuid:, llaves y
#     guiones (uuid.UUID acepta, por int(), separadores "_" que Java rechaza).
# Divergencias residuales documentadas: espacios Unicode no ASCII en la
# comprobacion de texto vacio y mayusculas/minusculas en "T"/"Z".
# ============================================================

import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

MALFORMED_UTF8 = "malformed_utf8"
MALFORMED_JSON = "malformed_json"
NOT_AN_OBJECT = "not_an_object"
FIELD_SET_MISMATCH = "field_set_mismatch"
INVALID_TEXT_FIELD = "invalid_text_field"
UNKNOWN_EVENT_TYPE = "unknown_event_type"
WRONG_CURRENCY = "wrong_currency"
INVALID_AMOUNT_TYPE = "invalid_amount_type"
AMOUNT_OUT_OF_RANGE = "amount_out_of_range"
INVALID_TIMESTAMP = "invalid_timestamp"
TIMESTAMP_NOT_UTC = "timestamp_not_utc"
INVALID_TRANSACTION_ID = "invalid_transaction_id"

REQUIRED_FIELDS = frozenset({"transaction_id", "user_id", "event_type", "amount", "currency", "timestamp"})
TEXT_FIELDS = ("transaction_id", "user_id", "event_type", "currency", "timestamp")
LAKEHOUSE_TYPES = frozenset({"PURCHASE", "REFUND"})
LEGACY_TYPES = frozenset({"compra", "pago", "devolucion"})
MAX_AMOUNT = 50000.0

_HEX32 = re.compile(r"[0-9a-fA-F]{32}")
_ISO_EXTENDED = re.compile(
    r"(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}(?::\d{2}(?:\.(\d{1,9}))?)?)(Z|[+-]\d{2}:\d{2}(?::\d{2})?)"
)
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True)
class ContractResult:
    valid: bool
    reason: str | None
    event: dict | None = None            # objeto JSON leido (si lo hubo)
    transaction_id: str | None = None    # UUID canonico (solo validos)
    event_time: datetime | None = None   # UTC (solo validos)

    @property
    def event_time_ms(self):
        if self.event_time is None:
            return None
        return (self.event_time - _EPOCH) // timedelta(milliseconds=1)


def _reject_constant(token):
    # NaN/Infinity no son JSON estandar; Jackson tambien los rechaza.
    raise ValueError(f"constante JSON no permitida: {token}")


def canonical_uuid(value):
    """Forma canonica en minusculas, o None (misma regla que Java)."""
    text = value.replace("urn:", "").replace("uuid:", "").strip("{}").replace("-", "")
    if not _HEX32.fullmatch(text):
        return None
    text = text.lower()
    return f"{text[:8]}-{text[8:12]}-{text[12:16]}-{text[16:20]}-{text[20:]}"


def parse_timestamp(value):
    """datetime con zona, o None si no es ISO 8601 extendido con offset."""
    if not isinstance(value, str):
        return None
    match = _ISO_EXTENDED.fullmatch(value)
    if not match:
        return None
    date_part, time_part, fraction, offset = match.groups()
    if fraction and len(fraction) > 6:
        # Java admite hasta nanosegundos; Python, microsegundos: se trunca.
        time_part = time_part[: time_part.index(".") + 7]
    try:
        return datetime.fromisoformat(f"{date_part}T{time_part}{'+00:00' if offset == 'Z' else offset}")
    except ValueError:
        return None


def check_event(event):
    """Valida un objeto ya interpretado. Devuelve ContractResult."""
    if not isinstance(event, dict):
        return ContractResult(False, NOT_AN_OBJECT)

    def reject(reason):
        return ContractResult(False, reason, event)

    if set(event) != REQUIRED_FIELDS:
        return reject(FIELD_SET_MISMATCH)
    for field in TEXT_FIELDS:
        if not isinstance(event[field], str) or not event[field].strip():
            return reject(INVALID_TEXT_FIELD)
    event_type = event["event_type"]
    if event_type not in LAKEHOUSE_TYPES and event_type not in LEGACY_TYPES:
        return reject(UNKNOWN_EVENT_TYPE)
    if event["currency"] != "ARS":
        return reject(WRONG_CURRENCY)
    amount = event["amount"]
    if isinstance(amount, bool) or not isinstance(amount, (int, float)):
        return reject(INVALID_AMOUNT_TYPE)
    minimum = 0.01 if event_type in LAKEHOUSE_TYPES else 100.0
    if not (minimum <= amount <= MAX_AMOUNT):
        return reject(AMOUNT_OUT_OF_RANGE)
    parsed = parse_timestamp(event["timestamp"])
    if parsed is None:
        return reject(INVALID_TIMESTAMP)
    if parsed.utcoffset() != timedelta(0):
        return reject(TIMESTAMP_NOT_UTC)
    canonical = canonical_uuid(event["transaction_id"])
    if canonical is None:
        return reject(INVALID_TRANSACTION_ID)
    return ContractResult(True, None, event, canonical, parsed.astimezone(timezone.utc))


def parse_payload(data):
    """Valida un payload de Kinesis (bytes o texto); nunca lanza por datos invalidos."""
    if isinstance(data, (bytes, bytearray, memoryview)):
        try:
            text = bytes(data).decode("utf-8")
        except UnicodeDecodeError:
            return ContractResult(False, MALFORMED_UTF8)
    else:
        text = data
    try:
        event = json.loads(text, parse_constant=_reject_constant)
    except (json.JSONDecodeError, ValueError, RecursionError):
        return ContractResult(False, MALFORMED_JSON)
    return check_event(event)
