package com.dataengineering;

import java.time.Duration;

import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;

/**
 * Event time y watermarks aplicados en la fuente (fromSource).
 *
 * Con la fuente FLIP-27 del conector Kinesis, Flink crea un generador por
 * split (shard) y combina sus watermarks: el watermark del operador es el
 * minimo entre los splits activos; los splits ociosos (sin eventos durante la
 * idleness) no lo retienen.
 */
public final class EventTime {

    private EventTime() {
    }

    public static WatermarkStrategy<ParsedEvent> strategy(JobSettings settings) {
        long outOfOrdernessMs = settings.watermarkSeconds * 1000L;
        return WatermarkStrategy
                .<ParsedEvent>forGenerator(context -> new ValidEventWatermarks(outOfOrdernessMs))
                .withTimestampAssigner(new ValidEventTimestamps())
                .withIdleness(Duration.ofSeconds(settings.idlenessSeconds));
    }

    /**
     * Validos: event time del payload. Invalidos: timestamp de llegada a
     * Kinesis informado por el conector; no se usa para ventanas.
     */
    public static class ValidEventTimestamps implements SerializableTimestampAssigner<ParsedEvent> {

        private static final long serialVersionUID = 1L;

        @Override
        public long extractTimestamp(ParsedEvent event, long recordTimestamp) {
            return event.valid ? event.eventTimeMs : recordTimestamp;
        }
    }

    /**
     * Desorden acotado, igual a BoundedOutOfOrdernessWatermarks, pero solo
     * los eventos validos hacen avanzar el watermark: un invalido (incluso con
     * fecha futura) no lo adelanta.
     */
    public static class ValidEventWatermarks implements WatermarkGenerator<ParsedEvent> {

        private final long outOfOrdernessMs;
        private long maxTimestamp;

        public ValidEventWatermarks(long outOfOrdernessMs) {
            this.outOfOrdernessMs = outOfOrdernessMs;
            this.maxTimestamp = Long.MIN_VALUE + outOfOrdernessMs + 1;
        }

        @Override
        public void onEvent(ParsedEvent event, long eventTimestamp, WatermarkOutput output) {
            if (event.valid) {
                maxTimestamp = Math.max(maxTimestamp, eventTimestamp);
            }
        }

        @Override
        public void onPeriodicEmit(WatermarkOutput output) {
            output.emitWatermark(new Watermark(maxTimestamp - outOfOrdernessMs - 1));
        }
    }
}
