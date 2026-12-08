package com.dataengineering;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Iterator;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Contrato de eventos del pipeline, equivalente al de las ramas Python:
 * producer_flink.validate_event (productor y consumidor PostgreSQL) mas el
 * formato UUID de transaction_id que el consumidor exige al persistir.
 *
 * Solo los errores de datos se clasifican como invalidos: cada regla se
 * comprueba de forma explicita y unicamente se capturan las excepciones de
 * interpretacion de JSON, UTF-8 y fechas. Cualquier otra excepcion se propaga.
 */
public final class EventContract {

    public static final String MALFORMED_UTF8 = "malformed_utf8";
    public static final String MALFORMED_JSON = "malformed_json";
    public static final String NOT_AN_OBJECT = "not_an_object";
    public static final String FIELD_SET_MISMATCH = "field_set_mismatch";
    public static final String INVALID_TEXT_FIELD = "invalid_text_field";
    public static final String UNKNOWN_EVENT_TYPE = "unknown_event_type";
    public static final String WRONG_CURRENCY = "wrong_currency";
    public static final String INVALID_AMOUNT_TYPE = "invalid_amount_type";
    public static final String AMOUNT_OUT_OF_RANGE = "amount_out_of_range";
    public static final String INVALID_TIMESTAMP = "invalid_timestamp";
    public static final String TIMESTAMP_NOT_UTC = "timestamp_not_utc";
    public static final String INVALID_TRANSACTION_ID = "invalid_transaction_id";

    static final Set<String> REQUIRED_FIELDS = Set.of(
            "transaction_id", "user_id", "event_type", "amount", "currency", "timestamp");

    // Tipos aceptados por validate_event: los del contrato Lakehouse y los
    // heredados de pre-entregas anteriores (con importe minimo distinto).
    static final Set<String> LAKEHOUSE_TYPES = Set.of("PURCHASE", "REFUND");
    static final Set<String> LEGACY_TYPES = Set.of("compra", "pago", "devolucion");

    private static final double MAX_AMOUNT = 50000.0;
    private static final Pattern HEX32 = Pattern.compile("^[0-9a-fA-F]{32}$");

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private EventContract() {
    }

    /** Interpreta bytes de Kinesis; nunca lanza por datos invalidos. */
    public static ParsedEvent parse(byte[] bytes) {
        String text;
        try {
            text = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            return ParsedEvent.invalid(MALFORMED_UTF8, new String(bytes, StandardCharsets.UTF_8));
        }
        return parse(text);
    }

    /** Interpreta un payload de texto; nunca lanza por datos invalidos. */
    public static ParsedEvent parse(String payload) {
        JsonNode json;
        try {
            json = MAPPER.readTree(payload);
        } catch (JsonProcessingException e) {
            return ParsedEvent.invalid(MALFORMED_JSON, payload);
        }
        if (json == null || json.isMissingNode()) {
            // Payload vacio o solo espacios: json.loads tambien lo rechaza.
            return ParsedEvent.invalid(MALFORMED_JSON, payload);
        }
        if (!json.isObject()) {
            return ParsedEvent.invalid(NOT_AN_OBJECT, payload);
        }

        ParsedEvent event = ParsedEvent.invalid(null, payload);
        // Datos de diagnostico para la cuarentena, aun si el evento es invalido.
        event.transactionId = textOrNull(json, "transaction_id");
        event.userId = textOrNull(json, "user_id");
        event.eventType = textOrNull(json, "event_type");
        JsonNode amountNode = json.get("amount");
        if (amountNode != null && amountNode.isNumber()) {
            event.amount = amountNode.doubleValue();
        }
        event.eventTimeMs = utcMillisOrNull(textOrNull(json, "timestamp"));

        Set<String> fields = new TreeSet<>();
        for (Iterator<String> it = json.fieldNames(); it.hasNext(); ) {
            fields.add(it.next());
        }
        if (!fields.equals(new TreeSet<>(REQUIRED_FIELDS))) {
            return reject(event, FIELD_SET_MISMATCH);
        }
        for (String field : new String[] {"transaction_id", "user_id", "event_type", "currency", "timestamp"}) {
            JsonNode node = json.get(field);
            if (!node.isTextual() || node.asText().strip().isEmpty()) {
                return reject(event, INVALID_TEXT_FIELD);
            }
        }
        String eventType = json.get("event_type").asText();
        if (!LAKEHOUSE_TYPES.contains(eventType) && !LEGACY_TYPES.contains(eventType)) {
            return reject(event, UNKNOWN_EVENT_TYPE);
        }
        if (!"ARS".equals(json.get("currency").asText())) {
            return reject(event, WRONG_CURRENCY);
        }
        if (!amountNode.isNumber()) {
            return reject(event, INVALID_AMOUNT_TYPE);
        }
        double amount = amountNode.doubleValue();
        double minimum = LAKEHOUSE_TYPES.contains(eventType) ? 0.01 : 100.0;
        if (!(amount >= minimum && amount <= MAX_AMOUNT)) {
            return reject(event, AMOUNT_OUT_OF_RANGE);
        }
        String timestamp = json.get("timestamp").asText();
        OffsetDateTime parsedTime = parseTimestamp(timestamp);
        if (parsedTime == null) {
            return reject(event, INVALID_TIMESTAMP);
        }
        if (parsedTime.getOffset().getTotalSeconds() != 0) {
            return reject(event, TIMESTAMP_NOT_UTC);
        }
        String canonicalId = canonicalUuid(json.get("transaction_id").asText());
        if (canonicalId == null) {
            return reject(event, INVALID_TRANSACTION_ID);
        }

        event.valid = true;
        event.reason = null;
        event.transactionId = canonicalId;
        event.eventTimeMs = parsedTime.toInstant().toEpochMilli();
        return event;
    }

    /**
     * Misma normalizacion que uuid.UUID de Python: admite prefijos urn:/uuid:,
     * llaves y guiones; exige 32 digitos hexadecimales. Devuelve la forma
     * canonica en minusculas, igual a la que persiste PostgreSQL.
     */
    static String canonicalUuid(String value) {
        String hex = value.replace("urn:", "").replace("uuid:", "");
        int start = 0;
        int end = hex.length();
        while (start < end && (hex.charAt(start) == '{' || hex.charAt(start) == '}')) {
            start++;
        }
        while (end > start && (hex.charAt(end - 1) == '{' || hex.charAt(end - 1) == '}')) {
            end--;
        }
        hex = hex.substring(start, end).replace("-", "");
        if (!HEX32.matcher(hex).matches()) {
            return null;
        }
        hex = hex.toLowerCase(Locale.ROOT);
        return hex.substring(0, 8) + "-" + hex.substring(8, 12) + "-" + hex.substring(12, 16) + "-"
                + hex.substring(16, 20) + "-" + hex.substring(20);
    }

    /** ISO 8601 extendido con desplazamiento explicito (separador T o espacio). */
    static OffsetDateTime parseTimestamp(String value) {
        if (value == null) {
            return null;
        }
        String normalized = value.length() > 10 && value.charAt(10) == ' '
                ? value.substring(0, 10) + "T" + value.substring(11)
                : value;
        try {
            return OffsetDateTime.parse(normalized, DateTimeFormatter.ISO_OFFSET_DATE_TIME);
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    private static Long utcMillisOrNull(String value) {
        OffsetDateTime parsed = parseTimestamp(value);
        return parsed == null ? null : parsed.toInstant().toEpochMilli();
    }

    private static String textOrNull(JsonNode json, String field) {
        JsonNode node = json.get(field);
        return node != null && node.isTextual() ? node.asText() : null;
    }

    private static ParsedEvent reject(ParsedEvent event, String reason) {
        event.valid = false;
        event.reason = reason;
        return event;
    }

    /** Deserializador de la fuente Kinesis: un registro por mensaje, sin excepciones por datos. */
    public static class Deserializer implements DeserializationSchema<ParsedEvent> {

        private static final long serialVersionUID = 1L;

        @Override
        public ParsedEvent deserialize(byte[] message) {
            return parse(message);
        }

        @Override
        public boolean isEndOfStream(ParsedEvent nextElement) {
            return false;
        }

        @Override
        public TypeInformation<ParsedEvent> getProducedType() {
            return TypeInformation.of(ParsedEvent.class);
        }
    }
}
