package com.dataengineering;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

class EventTimeAndRoutingTest {

    private static final JobSettings DEFAULTS = JobSettings.from(Map.of());
    private static final long DAY_MS = 24L * 3600 * 1000;

    private static ParsedEvent valid(String id, long eventTimeMs) {
        ParsedEvent event = new ParsedEvent();
        event.valid = true;
        event.transactionId = id;
        event.eventType = "PURCHASE";
        event.amount = 10.0;
        event.eventTimeMs = eventTimeMs;
        event.rawPayload = "{\"transaction_id\":\"" + id + "\"}";
        return event;
    }

    private static ParsedEvent invalid(Long eventTimeMs) {
        ParsedEvent event = ParsedEvent.invalid(EventContract.WRONG_CURRENCY, "{}");
        event.eventTimeMs = eventTimeMs;
        return event;
    }

    private static final class CapturingOutput implements WatermarkOutput {
        final List<Long> watermarks = new ArrayList<>();

        @Override
        public void emitWatermark(Watermark watermark) {
            watermarks.add(watermark.getTimestamp());
        }

        @Override
        public void markIdle() {
        }

        @Override
        public void markActive() {
        }
    }

    // ---------- Configuracion ----------

    @Test
    void agreedDefaultsAndOverrides() {
        assertEquals(60, DEFAULTS.windowSeconds);
        assertEquals(10, DEFAULTS.watermarkSeconds);
        assertEquals(30, DEFAULTS.idlenessSeconds);
        assertEquals(0, DEFAULTS.allowedLatenessSeconds);
        assertEquals(24, DEFAULTS.dedupTtlHours);
        assertEquals(60, DEFAULTS.checkpointIntervalSeconds);
        assertEquals("late_events", DEFAULTS.lateTable);
        assertEquals("invalid_events", DEFAULTS.invalidTable);
        assertEquals(30, JobSettings.from(Map.of("FLINK_WINDOW_SECONDS", "30", "FLINK_WATERMARK_SECONDS", " ")).windowSeconds);
        assertThrows(IllegalArgumentException.class, () -> JobSettings.from(Map.of("FLINK_WINDOW_SECONDS", "0")));
        assertThrows(IllegalArgumentException.class, () -> JobSettings.from(Map.of("FLINK_DEDUP_TTL_HOURS", "x")));
        assertThrows(IllegalArgumentException.class, () -> JobSettings.from(Map.of("FLINK_LATE_TABLE", "late-events")));
        assertThrows(IllegalArgumentException.class, () -> JobSettings.from(Map.of("FLINK_LATE_TABLE", "invalid_events")));
    }

    // ---------- Event time y watermarks ----------

    @Test
    void timestampAssignerUsesPayloadOnlyForValidEvents() {
        EventTime.ValidEventTimestamps assigner = new EventTime.ValidEventTimestamps();
        assertEquals(5_000L, assigner.extractTimestamp(valid("a", 5_000L), 99L));
        assertEquals(99L, assigner.extractTimestamp(invalid(9_999_999_999_999L), 99L));
    }

    @Test
    void invalidEventsDoNotAdvanceWatermarkEvenWithFutureTimestamps() {
        EventTime.ValidEventWatermarks generator = new EventTime.ValidEventWatermarks(10_000L);
        CapturingOutput output = new CapturingOutput();
        generator.onEvent(valid("a", 100_000L), 100_000L, output);
        generator.onEvent(invalid(9_999_999_999_999L), 9_999_999_999_999L, output);
        generator.onEvent(valid("b", 95_000L), 95_000L, output);
        generator.onPeriodicEmit(output);
        assertEquals(List.of(100_000L - 10_000L - 1), output.watermarks);
        generator.onEvent(valid("c", 130_000L), 130_000L, output);
        generator.onPeriodicEmit(output);
        assertEquals(130_000L - 10_000L - 1, output.watermarks.get(1));
    }

    // ---------- Clasificacion de tardios ----------

    @Test
    void lateRuleMatchesWindowOperator() {
        // Ventana [60000, 120000): maxTimestamp 119999.
        assertFalse(EventRouting.isLate(60_500L, 60_000L, 0L, 119_998L));
        assertTrue(EventRouting.isLate(60_500L, 60_000L, 0L, 119_999L));
        assertFalse(EventRouting.isLate(60_500L, 60_000L, 5_000L, 119_999L));
        assertFalse(EventRouting.isLate(120_000L, 60_000L, 0L, 119_999L));
    }

    // ---------- Validacion: invalidos a salida lateral ----------

    @Test
    void invalidEventsGoToSideOutput() throws Exception {
        try (OneInputStreamOperatorTestHarness<ParsedEvent, ParsedEvent> harness =
                     new OneInputStreamOperatorTestHarness<>(new ProcessOperator<>(new EventRouting.ValidateContract()))) {
            harness.open();
            harness.processElement(valid("a", 1_000L), 1_000L);
            harness.processElement(invalid(null), 2_000L);
            assertEquals(List.of("a"), ids(harness.extractOutputValues()));
            List<ParsedEvent> rejected = values(harness.getSideOutput(EventRouting.INVALID));
            assertEquals(1, rejected.size());
            assertEquals(EventContract.WRONG_CURRENCY, rejected.get(0).reason);
        }
    }

    // ---------- Deduplicacion y tardios ----------

    private static KeyedOneInputStreamOperatorTestHarness<String, ParsedEvent, ParsedEvent> dedupHarness()
            throws Exception {
        KeyedOneInputStreamOperatorTestHarness<String, ParsedEvent, ParsedEvent> harness =
                new KeyedOneInputStreamOperatorTestHarness<>(
                        new KeyedProcessOperator<>(new EventRouting.DeduplicateAndClassify(DEFAULTS)),
                        new ParsedEvent.ByTransactionId(), Types.STRING);
        harness.setStateTtlProcessingTime(0L);
        harness.open();
        return harness;
    }

    @Test
    void keepsFirstValidEventAndDiscardsDuplicates() throws Exception {
        try (KeyedOneInputStreamOperatorTestHarness<String, ParsedEvent, ParsedEvent> harness = dedupHarness()) {
            harness.processElement(valid("a", 61_000L), 61_000L);
            ParsedEvent duplicate = valid("a", 62_000L);
            harness.processElement(duplicate, 62_000L);
            harness.processElement(valid("b", 63_000L), 63_000L);
            List<ParsedEvent> out = harness.extractOutputValues();
            assertEquals(List.of("a", "b"), ids(out));
            assertEquals(61_000L, out.get(0).eventTimeMs);
            assertTrue(values(harness.getSideOutput(EventRouting.LATE)).isEmpty());
        }
    }

    @Test
    void lateEventsGoToSideOutputAndTheirDuplicatesAreNotRequarantined() throws Exception {
        try (KeyedOneInputStreamOperatorTestHarness<String, ParsedEvent, ParsedEvent> harness = dedupHarness()) {
            harness.processWatermark(119_999L);
            harness.processElement(valid("late", 60_500L), 60_500L);
            harness.processElement(valid("late", 60_500L), 60_500L);
            harness.processElement(valid("ontime", 120_500L), 120_500L);
            assertEquals(List.of("ontime"), ids(harness.extractOutputValues()));
            List<ParsedEvent> late = values(harness.getSideOutput(EventRouting.LATE));
            assertEquals(List.of("late"), ids(late));
            assertEquals(EventRouting.REASON_WINDOW_CLOSED, late.get(0).reason);
        }
    }

    @Test
    void deduplicationHorizonIsTheProcessingTimeTtl() throws Exception {
        try (KeyedOneInputStreamOperatorTestHarness<String, ParsedEvent, ParsedEvent> harness = dedupHarness()) {
            harness.processElement(valid("a", 61_000L), 61_000L);
            harness.setStateTtlProcessingTime(DAY_MS - 1);
            harness.processElement(valid("a", 61_000L), 61_000L);
            harness.setStateTtlProcessingTime(DAY_MS + 1);
            harness.processElement(valid("a", 61_000L), 61_000L);
            assertEquals(List.of("a", "a"), ids(harness.extractOutputValues()));
        }
    }

    @Test
    void ttlConfigurationMatchesAgreement() {
        StateTtlConfig config = EventRouting.DeduplicateAndClassify.ttlConfig(DEFAULTS);
        assertEquals(DAY_MS, config.getTimeToLive().toMillis());
        assertEquals(StateTtlConfig.UpdateType.OnCreateAndWrite, config.getUpdateType());
        assertEquals(StateTtlConfig.StateVisibility.NeverReturnExpired, config.getStateVisibility());
        assertEquals(StateTtlConfig.TtlTimeCharacteristic.ProcessingTime, config.getTtlTimeCharacteristic());
    }

    // ---------- Cuarentena ----------

    @Test
    void quarantineRowKeepsPayloadAndNullableFields() {
        ParsedEvent malformed = ParsedEvent.invalid(EventContract.MALFORMED_JSON, "{roto");
        var row = Quarantine.toRow(Quarantine.KIND_INVALID, "invalid", malformed, 1_000L);
        assertEquals("INVALID", row.getString(0).toString());
        assertEquals(EventContract.MALFORMED_JSON, row.getString(1).toString());
        assertTrue(row.isNullAt(2));
        assertTrue(row.isNullAt(3));
        assertEquals("{roto", row.getString(5).toString());
        var late = Quarantine.toRow(Quarantine.KIND_LATE, "fallback", valid("x", 5_000L), 1_000L);
        assertEquals("fallback", late.getString(1).toString());
        assertEquals(5_000L, late.getTimestamp(3, 6).getMillisecond());
        assertEquals(10.0, late.getDouble(7));
        assertEquals(8, Quarantine.schema().columns().size());
    }

    private static List<ParsedEvent> values(java.util.Collection<StreamRecord<ParsedEvent>> records) {
        return records == null ? List.of()
                : records.stream().map(StreamRecord::getValue).collect(Collectors.toList());
    }

    private static List<String> ids(List<ParsedEvent> events) {
        return events.stream().map(e -> e.transactionId).collect(Collectors.toList());
    }
}
