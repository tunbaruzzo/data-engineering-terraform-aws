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
import java.util.Base64;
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

    /**
     * Fixture compartido con las pruebas Python (tests/fixtures/contract_cases.jsonl):
     * mismos payloads y mismos resultados esperados, declarados en el fixture.
     */
    @Test
    void sharedContractFixtureMatchesExpectedResults() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        List<JsonNode> cases = new ArrayList<>();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                getClass().getResourceAsStream("/contract_cases.jsonl"), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.isBlank()) {
                    cases.add(mapper.readTree(line));
                }
            }
        }
        int producerInvalid = 0;
        for (JsonNode c : cases) {
            String id = c.get("id").asText();
            ParsedEvent event = c.has("payload_b64")
                    ? EventContract.parse(Base64.getDecoder().decode(c.get("payload_b64").asText()))
                    : EventContract.parse(c.get("payload").asText().getBytes(StandardCharsets.UTF_8));
            assertEquals(c.get("expected_valid").asBoolean(), event.valid, id);
            JsonNode reason = c.get("expected_reason");
            assertEquals(reason.isNull() ? null : reason.asText(), event.reason, id);
            if (event.valid) {
                assertEquals(c.get("expected_transaction_id").asText(), event.transactionId, id);
                assertEquals(c.get("expected_event_time_ms").asLong(), event.eventTimeMs.longValue(), id);
            }
            if (id.startsWith("producer_invalid_")) {
                producerInvalid++;
                String kind = id.substring("producer_invalid_".length());
                assertEquals(PRODUCER_KINDS.get(kind), event.reason, id);
            }
        }
        assertEquals(7, producerInvalid);
        assertTrue(cases.stream().anyMatch(c -> c.get("expected_valid").asBoolean()));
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
