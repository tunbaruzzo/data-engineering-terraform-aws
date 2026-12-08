package com.dataengineering;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Enrutamiento de eventos: validacion del contrato, deduplicacion y
 * clasificacion de tardios. Cada salida lateral conserva el payload original.
 */
public final class EventRouting {

    public static final OutputTag<ParsedEvent> INVALID =
            new OutputTag<>("invalid-events", TypeInformation.of(ParsedEvent.class));

    public static final OutputTag<ParsedEvent> LATE =
            new OutputTag<>("late-events", TypeInformation.of(ParsedEvent.class));

    /** Salida lateral de la ventana: red de seguridad, normalmente vacia. */
    public static final OutputTag<ParsedEvent> LATE_AT_WINDOW =
            new OutputTag<>("late-events-at-window", TypeInformation.of(ParsedEvent.class));

    public static final String REASON_WINDOW_CLOSED = "window_closed";
    public static final String REASON_WINDOW_CLOSED_AT_AGGREGATION = "window_closed_at_aggregation";

    private EventRouting() {
    }

    /**
     * Misma regla que WindowOperator: un evento es tardio si el ultimo
     * instante de su ventana mas la lateness permitida ya fue superado por el
     * watermark.
     */
    public static boolean isLate(long eventTimeMs, long windowMs, long allowedLatenessMs, long watermark) {
        long windowStart = TimeWindow.getWindowStartWithOffset(eventTimeMs, 0, windowMs);
        long windowMaxTimestamp = windowStart + windowMs - 1;
        return windowMaxTimestamp + allowedLatenessMs <= watermark;
    }

    /** Separa validos de invalidos sin lanzar excepciones por datos. */
    public static class ValidateContract extends ProcessFunction<ParsedEvent, ParsedEvent> {

        private static final long serialVersionUID = 1L;

        private transient Counter valid;
        private transient Counter invalid;

        @Override
        public void open(OpenContext openContext) {
            valid = getRuntimeContext().getMetricGroup().counter("validEvents");
            invalid = getRuntimeContext().getMetricGroup().counter("invalidEvents");
        }

        @Override
        public void processElement(ParsedEvent event, Context context, Collector<ParsedEvent> out) {
            if (event.valid) {
                valid.inc();
                out.collect(event);
            } else {
                invalid.inc();
                context.output(INVALID, event);
            }
        }
    }

    /**
     * Deduplicacion por transaction_id (se conserva el primer evento valido)
     * y clasificacion de tardios. Los duplicados se descartan antes de evaluar
     * la tardanza: no llegan a la agregacion ni a la cuarentena.
     *
     * El TTL usa tiempo de procesamiento: el horizonte de deduplicacion es
     * limitado y un replay sin restaurar el estado no conserva el historial.
     */
    public static class DeduplicateAndClassify extends KeyedProcessFunction<String, ParsedEvent, ParsedEvent> {

        private static final long serialVersionUID = 1L;

        private final JobSettings settings;

        private transient ValueState<Boolean> seen;
        private transient Counter duplicates;
        private transient Counter late;

        public DeduplicateAndClassify(JobSettings settings) {
            this.settings = settings;
        }

        static StateTtlConfig ttlConfig(JobSettings settings) {
            return StateTtlConfig.newBuilder(settings.dedupTtl())
                    .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                    .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                    .build();
        }

        @Override
        public void open(OpenContext openContext) {
            ValueStateDescriptor<Boolean> descriptor =
                    new ValueStateDescriptor<>("transaction-seen", Types.BOOLEAN);
            descriptor.enableTimeToLive(ttlConfig(settings));
            seen = getRuntimeContext().getState(descriptor);
            duplicates = getRuntimeContext().getMetricGroup().counter("duplicateEventsDiscarded");
            late = getRuntimeContext().getMetricGroup().counter("lateEvents");
        }

        @Override
        public void processElement(ParsedEvent event, Context context, Collector<ParsedEvent> out)
                throws Exception {
            if (seen.value() != null) {
                duplicates.inc();
                return;
            }
            seen.update(Boolean.TRUE);
            if (isLate(event.eventTimeMs, settings.windowMs(), settings.allowedLatenessMs(),
                    context.timerService().currentWatermark())) {
                late.inc();
                event.reason = REASON_WINDOW_CLOSED;
                context.output(LATE, event);
                return;
            }
            out.collect(event);
        }
    }
}
