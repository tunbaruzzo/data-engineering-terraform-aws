package com.dataengineering;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.DoubleType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;

/**
 * Esquema comun de las tablas de cuarentena Iceberg (late_events e
 * invalid_events). Los timestamps se guardan sin zona y representan UTC,
 * igual que window_start y window_end de transaction_metrics.
 */
public final class Quarantine {

    public static final String KIND_INVALID = "INVALID";
    public static final String KIND_LATE = "LATE";

    private Quarantine() {
    }

    public static Schema schema() {
        return new Schema(
                Types.NestedField.required(1, "kind", Types.StringType.get()),
                Types.NestedField.required(2, "reason", Types.StringType.get()),
                Types.NestedField.optional(3, "transaction_id", Types.StringType.get()),
                Types.NestedField.optional(4, "event_time", Types.TimestampType.withoutZone()),
                Types.NestedField.required(5, "processed_at", Types.TimestampType.withoutZone()),
                Types.NestedField.required(6, "raw_payload", Types.StringType.get()),
                Types.NestedField.optional(7, "event_type", Types.StringType.get()),
                Types.NestedField.optional(8, "amount", Types.DoubleType.get())
        );
    }

    public static PartitionSpec partitionSpec(Schema schema) {
        return PartitionSpec.builderFor(schema).day("processed_at").build();
    }

    public static InternalTypeInfo<RowData> typeInfo() {
        return InternalTypeInfo.of(RowType.of(
                new LogicalType[] {
                        new VarCharType(false, VarCharType.MAX_LENGTH),
                        new VarCharType(false, VarCharType.MAX_LENGTH),
                        new VarCharType(VarCharType.MAX_LENGTH),
                        new TimestampType(6),
                        new TimestampType(false, 6),
                        new VarCharType(false, VarCharType.MAX_LENGTH),
                        new VarCharType(VarCharType.MAX_LENGTH),
                        new DoubleType()
                },
                new String[] {
                        "kind", "reason", "transaction_id", "event_time",
                        "processed_at", "raw_payload", "event_type", "amount"
                }));
    }

    public static RowData toRow(String kind, String defaultReason, ParsedEvent event, long processedAtMs) {
        String reason = event.reason != null ? event.reason : defaultReason;
        return GenericRowData.of(
                StringData.fromString(kind),
                StringData.fromString(reason),
                event.transactionId == null ? null : StringData.fromString(event.transactionId),
                event.eventTimeMs == null ? null : TimestampData.fromEpochMillis(event.eventTimeMs),
                TimestampData.fromEpochMillis(processedAtMs),
                StringData.fromString(event.rawPayload == null ? "" : event.rawPayload),
                event.eventType == null ? null : StringData.fromString(event.eventType),
                event.amount
        );
    }

    /** Convierte eventos de una salida lateral en filas de cuarentena. */
    public static class ToRow implements MapFunction<ParsedEvent, RowData> {

        private static final long serialVersionUID = 1L;

        private final String kind;
        private final String defaultReason;

        public ToRow(String kind, String defaultReason) {
            this.kind = kind;
            this.defaultReason = defaultReason;
        }

        @Override
        public RowData map(ParsedEvent event) {
            return toRow(kind, defaultReason, event, System.currentTimeMillis());
        }
    }
}
