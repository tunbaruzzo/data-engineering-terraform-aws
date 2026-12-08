package com.dataengineering;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

class EventContractTest {

    private static final String VALID =
            "{\"transaction_id\":\"5b9c1f0e-3f6a-5d2b-9c1e-7a8b9c0d1e2f\",\"user_id\":\"user_0001\","
            + "\"event_type\":\"PURCHASE\",\"amount\":125.5,\"currency\":\"ARS\","
            + "\"timestamp\":\"2026-12-08T12:00:00.000+00:00\"}";

    // Motivo esperado en Java para cada tipo invalido del productor consolidado.
    private static final Map<String, String> PRODUCER_KINDS = Map.of(
            "malformed_json", EventContract.MALFORMED_JSON,
            "missing_field", EventContract.FIELD_SET_MISMATCH,
            "unknown_event_type", EventContract.UNKNOWN_EVENT_TYPE,
            "negative_amount", EventContract.AMOUNT_OUT_OF_RANGE,
            "naive_timestamp", EventContract.INVALID_TIMESTAMP,
            "non_uuid_id", EventContract.INVALID_TRANSACTION_ID,
            "wrong_currency", EventContract.WRONG_CURRENCY);

    private static String with(String field, String jsonValue) {
        return VALID.replaceFirst("\"" + field + "\":(\"[^\"]*\"|[0-9.]+)", "\"" + field + "\":" + jsonValue);
    }

    @Test
    void validEventIsAccepted() {
        ParsedEvent event = EventContract.parse(VALID);
        assertTrue(event.valid);
        assertNull(event.reason);
        assertEquals("PURCHASE", event.eventType);
        assertEquals(125.5, event.amount);
        assertEquals(1796731200000L, event.eventTimeMs);
        assertEquals(VALID, event.rawPayload);
    }

    @Test
    void producerBatchIsClassifiedLikeTheProducer() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        List<JsonNode> records = new ArrayList<>();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                getClass().getResourceAsStream("/producer-batch.jsonl"), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                records.add(mapper.readTree(line));
            }
        }
        assertEquals(46, records.size());
        int invalid = 0;
        for (JsonNode record : records) {
            ParsedEvent event = EventContract.parse(record.get("data").asText());
            String producerCase = record.get("case").asText();
            if ("invalid".equals(producerCase)) {
                invalid++;
                assertFalse(event.valid, record.toString());
                assertEquals(PRODUCER_KINDS.get(record.get("invalid_kind").asText()), event.reason);
            } else {
                assertTrue(event.valid, record.toString());
                assertEquals(record.get("transaction_id").asText(), event.transactionId);
            }
        }
        assertEquals(7, invalid);
    }

    @Test
    void rejectsContractViolationsWithReason() {
        Map<String, String> cases = Map.ofEntries(
                Map.entry("", EventContract.MALFORMED_JSON),
                Map.entry("{\"a\":1} extra", EventContract.MALFORMED_JSON),
                Map.entry("[1,2]", EventContract.NOT_AN_OBJECT),
                Map.entry("\"texto\"", EventContract.NOT_AN_OBJECT),
                Map.entry(VALID.replace("}", ",\"extra\":1}"), EventContract.FIELD_SET_MISMATCH),
                Map.entry(with("user_id", "\"   \""), EventContract.INVALID_TEXT_FIELD),
                Map.entry(with("user_id", "7"), EventContract.INVALID_TEXT_FIELD),
                Map.entry(with("amount", "true"), EventContract.INVALID_AMOUNT_TYPE),
                Map.entry(with("amount", "\"125.5\""), EventContract.INVALID_AMOUNT_TYPE),
                Map.entry(with("amount", "null"), EventContract.INVALID_AMOUNT_TYPE),
                Map.entry(with("amount", "0"), EventContract.AMOUNT_OUT_OF_RANGE),
                Map.entry(with("amount", "50000.01"), EventContract.AMOUNT_OUT_OF_RANGE),
                Map.entry(with("timestamp", "\"fecha-invalida\""), EventContract.INVALID_TIMESTAMP),
                Map.entry(with("timestamp", "\"2026-12-08T09:00:00-03:00\""), EventContract.TIMESTAMP_NOT_UTC),
                Map.entry(with("transaction_id", "\"1234\""), EventContract.INVALID_TRANSACTION_ID));
        cases.forEach((payload, reason) -> {
            ParsedEvent event = EventContract.parse(payload);
            assertFalse(event.valid, payload);
            assertEquals(reason, event.reason, payload);
            assertEquals(payload, event.rawPayload);
        });
    }

    @Test
    void legacyTypesKeepTheirMinimumAmount() {
        assertFalse(EventContract.parse(with("event_type", "\"compra\"").replace("125.5", "50")).valid);
        assertTrue(EventContract.parse(with("event_type", "\"compra\"")).valid);
    }

    @Test
    void acceptsZuluTimestampAndNormalizesUuid() {
        ParsedEvent zulu = EventContract.parse(with("timestamp", "\"2026-12-08T12:00:00Z\""));
        assertTrue(zulu.valid);
        assertEquals(1796731200000L, zulu.eventTimeMs);
        ParsedEvent upper = EventContract.parse(with("transaction_id", "\"5B9C1F0E3F6A5D2B9C1E7A8B9C0D1E2F\""));
        assertTrue(upper.valid);
        assertEquals("5b9c1f0e-3f6a-5d2b-9c1e-7a8b9c0d1e2f", upper.transactionId);
        assertEquals("5b9c1f0e-3f6a-5d2b-9c1e-7a8b9c0d1e2f",
                EventContract.canonicalUuid("urn:uuid:{5b9c1f0e-3f6a-5d2b-9c1e-7a8b9c0d1e2f}"));
    }

    @Test
    void invalidEventsKeepDiagnosticFieldsWhenAvailable() {
        ParsedEvent event = EventContract.parse(with("currency", "\"USD\""));
        assertFalse(event.valid);
        assertEquals("PURCHASE", event.eventType);
        assertEquals(125.5, event.amount);
        assertNotNull(event.eventTimeMs);
    }

    @Test
    void deserializerNeverThrowsOnBinaryData() {
        EventContract.Deserializer deserializer = new EventContract.Deserializer();
        ParsedEvent binary = deserializer.deserialize(new byte[] {(byte) 0xC3, (byte) 0x28, 0x00, (byte) 0xFF});
        assertFalse(binary.valid);
        assertEquals(EventContract.MALFORMED_UTF8, binary.reason);
        assertTrue(deserializer.deserialize(VALID.getBytes(StandardCharsets.UTF_8)).valid);
        assertEquals(ParsedEvent.class, deserializer.getProducedType().getTypeClass());
    }
}
