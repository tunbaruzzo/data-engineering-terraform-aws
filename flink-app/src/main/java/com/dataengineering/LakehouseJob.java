package com.dataengineering;

// ============================================================
// DATA ENGINEERING - CAPSTONE REALTIME
// KINESIS -> FLINK -> ICEBERG
// LOCAL: JDBC CATALOG + POSTGRESQL + LOCALSTACK
// AWS: GLUE CATALOG + AMAZON S3 (Managed Service for Apache Flink)
// Base: Pre-entrega 05. Capstone 1.6: parser tolerante, watermarks por
// shard, deduplicacion con TTL, tardios e invalidos en cuarentena Iceberg.
// ============================================================

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

// Propiedades de ejecucion de Managed Service for Apache Flink
import com.amazonaws.services.kinesisanalytics.runtime.KinesisAnalyticsRuntime;

// Apache Flink
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// Kinesis
import org.apache.flink.connector.kinesis.source.KinesisStreamsSource;
import org.apache.flink.connector.kinesis.source.config.KinesisSourceConfigOptions;

// Tipos internos de Flink
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.DoubleType;

// Apache Iceberg
import org.apache.iceberg.Schema;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.IcebergSink;
import org.apache.iceberg.types.Types;

public class LakehouseJob {

    private static final Logger LOG = LoggerFactory.getLogger(LakehouseJob.class);

    // Nombre del job en modo LOCAL. scripts/Submit-CapstoneFlinkJob.ps1 lo
    // busca literalmente en este archivo para detectar el job activo.
    public static final String LOCAL_JOB_NAME = "Capstone - Local Iceberg Lakehouse";

    // ========================================================
    // CONFIGURACION DE EJECUCION (LOCAL O AWS)
    // ========================================================

    // LOCAL: un argumento (ARN del stream) y variables de entorno del
    // laboratorio. AWS: sin argumentos; propiedades de Managed Flink.
    // RuntimeConfig valida cada modo antes de cualquier conexion.
    static RuntimeConfig resolveConfig(String[] args) {

        if (args.length > 0) {

            return RuntimeConfig.forLocal(System.getenv(), args);
        }

        Map<String, Properties> groups;

        try {

            groups = KinesisAnalyticsRuntime.getApplicationProperties();

        } catch (IOException e) {

            throw new IllegalStateException(
                    "No se pudieron leer las propiedades de Managed Flink", e
            );
        }

        return RuntimeConfig.forAws(groups, System.getenv());
    }

    // ========================================================
    // CATALOGO ICEBERG: JDBC (LOCAL) O GLUE (AWS)
    // ========================================================

    private static CatalogLoader createCatalogLoader(RuntimeConfig config) {

        return CatalogLoader.custom(
                config.catalogName,
                new HashMap<>(config.catalogProperties()),
                new org.apache.hadoop.conf.Configuration(false),
                config.catalogImpl
        );
    }

    // ========================================================
    // DEFINICION DE LA TABLA ICEBERG
    // ========================================================

    private static void createIcebergTable(
            RuntimeConfig config,
            CatalogLoader catalogLoader,
            TableIdentifier identifier,
            Schema schema,
            PartitionSpec partitionSpec) {

        Catalog catalog = catalogLoader.loadCatalog();

        SupportsNamespaces namespaces =
                (SupportsNamespaces) catalog;

        Namespace namespace = Namespace.of(config.database);

        // Crear el namespace si todavia no existe (solo LOCAL). En AWS la
        // base Glue la administra Terraform y el rol no puede crearla.
        if (!namespaces.namespaceExists(namespace)) {

            if (config.requireExistingNamespace) {

                throw new IllegalStateException(
                        "La base del catalogo no existe: " + config.database
                );
            }

            namespaces.createNamespace(namespace);
        }

        // Conservar los datos si la tabla ya existe.
        if (catalog.tableExists(identifier)) {

            return;
        }

        Map<String, String> tableProperties =
                new HashMap<>();

        tableProperties.put("format-version", "2");

        tableProperties.put(
                "write.format.default",
                "parquet"
        );

        // LOCAL: ubicacion por defecto del catalogo JDBC (sin cambios).
        // AWS: misma convencion que la tabla declarada por Terraform.
        String location = config.tableLocation(identifier.name());

        if (location == null) {

            catalog.createTable(
                    identifier,
                    schema,
                    partitionSpec,
                    tableProperties
            );

        } else {

            catalog.createTable(
                    identifier,
                    schema,
                    partitionSpec,
                    location,
                    tableProperties
            );
        }
    }

    // Mismo esquema utilizado en AWS.
    private static Schema metricsSchema() {

        return new Schema(

                Types.NestedField.required(
                        1, "window_start",
                        Types.TimestampType.withoutZone()
                ),

                Types.NestedField.required(
                        2, "window_end",
                        Types.TimestampType.withoutZone()
                ),

                Types.NestedField.required(
                        3, "event_type",
                        Types.StringType.get()
                ),

                Types.NestedField.required(
                        4, "transaction_count",
                        Types.LongType.get()
                ),

                Types.NestedField.optional(
                        5, "total_amount",
                        Types.DoubleType.get()
                ),

                Types.NestedField.optional(
                        6, "average_amount",
                        Types.DoubleType.get()
                )
        );
    }

    // Particionado diario derivado de window_start.
    private static PartitionSpec metricsPartitionSpec(Schema schema) {

        return PartitionSpec.builderFor(schema)
                .day("window_start")
                .build();
    }

    // ========================================================
    // ESTADO DE AGREGACION
    // ========================================================

    public static class MetricsAccumulator {

        public long count;
        public long amountCount;
        public double total;

        public MetricsAccumulator() {
        }
    }

    // ========================================================
    // AGREGACION INCREMENTAL POR VENTANA
    // ========================================================

    public static class MetricsAggregate implements
            AggregateFunction<
                    ParsedEvent,
                    MetricsAccumulator,
                    MetricsAccumulator> {

        @Override
        public MetricsAccumulator createAccumulator() {

            return new MetricsAccumulator();
        }

        @Override
        public MetricsAccumulator add(
                ParsedEvent event,
                MetricsAccumulator accumulator) {

            accumulator.count++;

            if (event.amount != null) {

                accumulator.total += event.amount;
                accumulator.amountCount++;
            }

            return accumulator;
        }

        @Override
        public MetricsAccumulator getResult(
                MetricsAccumulator accumulator) {

            return accumulator;
        }

        @Override
        public MetricsAccumulator merge(
                MetricsAccumulator first,
                MetricsAccumulator second) {

            first.count += second.count;

            first.amountCount += second.amountCount;

            first.total += second.total;

            return first;
        }
    }

    // ========================================================
    // CONVERSION AL ESQUEMA DE SALIDA ICEBERG
    // ========================================================

    public static class WindowMetrics extends
            ProcessWindowFunction<
                    MetricsAccumulator,
                    RowData,
                    String,
                    TimeWindow> {

        @Override
        public void process(
                String eventType,
                Context context,
                Iterable<MetricsAccumulator> elements,
                Collector<RowData> output) {

            MetricsAccumulator metrics =
                    elements.iterator().next();

            Double total = metrics.amountCount == 0
                    ? null
                    : metrics.total;

            Double average = metrics.amountCount == 0
                    ? null
                    : metrics.total / metrics.amountCount;

            GenericRowData row = GenericRowData.of(

                    TimestampData.fromEpochMillis(
                            context.window().getStart()
                    ),

                    TimestampData.fromEpochMillis(
                            context.window().getEnd()
                    ),

                    StringData.fromString(eventType),

                    metrics.count,

                    total,

                    average
            );

            output.collect(row);
        }
    }

    // ========================================================
    // TIPO DE FILA PARA FLINK E ICEBERG
    // ========================================================

    private static InternalTypeInfo<RowData> outputType() {

        return InternalTypeInfo.of(

                RowType.of(

                        new LogicalType[] {

                                new TimestampType(6),
                                new TimestampType(6),
                                new VarCharType(),
                                new BigIntType(),
                                new DoubleType(),
                                new DoubleType()
                        },

                        new String[] {

                                "window_start",
                                "window_end",
                                "event_type",
                                "transaction_count",
                                "total_amount",
                                "average_amount"
                        }
                )
        );
    }

    // ========================================================
    // APLICACION PRINCIPAL
    // ========================================================

    public static void main(String[] args)
            throws Exception {

        RuntimeConfig config = resolveConfig(args);

        // El driver JDBC solo se usa con el catalogo local; en la imagen
        // Flink del laboratorio esta en /opt/flink/lib (scope provided).
        if (config.mode == RuntimeConfig.Mode.LOCAL) {

            Class.forName("org.postgresql.Driver");
        }

        // Parametros temporales y de cuarentena (valores acordados por
        // defecto; sobrescribibles por FLINK_* o por el grupo JobSettings).
        JobSettings settings = config.settings;

        LOG.info("Configuracion efectiva del job: {}", config);

        // ====================================================
        // ENTORNO DE EJECUCION Y CHECKPOINTING
        // ====================================================

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment
                        .getExecutionEnvironment();

        // En AWS el paralelismo y los checkpoints los fija el servicio
        // (ParallelismConfiguration y CheckpointConfiguration en Terraform).
        if (config.parallelism != null) {

            env.setParallelism(config.parallelism);
        }

        if (config.manageCheckpointing) {

            // Iceberg confirma los archivos mediante checkpoints.
            env.enableCheckpointing(
                    settings.checkpointIntervalSeconds * 1000L,
                    CheckpointingMode.EXACTLY_ONCE
            );

            env.getCheckpointConfig()
                    .setCheckpointTimeout(120000L);

            env.getCheckpointConfig()
                    .setMaxConcurrentCheckpoints(1);
        }

        // ====================================================
        // INICIALIZAR CATALOGO Y TABLAS
        // ====================================================

        CatalogLoader catalogLoader =
                createCatalogLoader(config);

        TableIdentifier metricsTable =
                TableIdentifier.of(config.database, config.metricsTable);

        TableIdentifier lateTable =
                TableIdentifier.of(config.database, settings.lateTable);

        TableIdentifier invalidTable =
                TableIdentifier.of(config.database, settings.invalidTable);

        Schema metricsSchema = metricsSchema();

        createIcebergTable(
                config,
                catalogLoader,
                metricsTable,
                metricsSchema,
                metricsPartitionSpec(metricsSchema)
        );

        // Cuarentena: mismo esquema para tardios e invalidos.
        Schema quarantineSchema = Quarantine.schema();

        for (TableIdentifier quarantineTable
                : new TableIdentifier[] {lateTable, invalidTable}) {

            createIcebergTable(
                    config,
                    catalogLoader,
                    quarantineTable,
                    quarantineSchema,
                    Quarantine.partitionSpec(quarantineSchema)
            );
        }

        // ====================================================
        // FUENTE KINESIS - LOCALSTACK (LOCAL) O KINESIS DATA STREAMS (AWS)
        // ====================================================

        Configuration sourceConfig =
                new Configuration();

        // LOCAL: region, endpoint interno y credenciales ficticias por
        // entorno. AWS: region y cadena por defecto (rol de ejecucion).
        config.sourceProperties().forEach(sourceConfig::setString);

        sourceConfig.set(
                KinesisSourceConfigOptions.STREAM_INITIAL_POSITION,
                KinesisSourceConfigOptions.InitialPosition.TRIM_HORIZON
        );

        // Parser tolerante en la fuente: un registro invalido no lanza
        // excepciones y no detiene el job.
        KinesisStreamsSource<ParsedEvent> source =
                KinesisStreamsSource.<ParsedEvent>builder()
                        .setStreamArn(config.streamArn)
                        .setSourceConfig(sourceConfig)
                        .setDeserializationSchema(
                                new EventContract.Deserializer()
                        )
                        .build();

        // ====================================================
        // EVENT TIME Y VALIDACION
        // ====================================================

        // Watermarks generados en la fuente, por shard: el watermark del
        // operador es el minimo entre los shards activos. No se reasigna
        // un watermark global aguas abajo.
        DataStream<ParsedEvent> parsed = env

                .fromSource(
                        source,
                        EventTime.strategy(settings),
                        config.sourceName,
                        TypeInformation.of(ParsedEvent.class)
                )

                .uid("kinesis-source");

        SingleOutputStreamOperator<ParsedEvent> valid = parsed

                .process(new EventRouting.ValidateContract())

                .name("Validate contract")

                .uid("validate-contract");

        // ====================================================
        // DEDUPLICACION Y TARDIOS
        // ====================================================

        SingleOutputStreamOperator<ParsedEvent> onTime = valid

                .keyBy(new ParsedEvent.ByTransactionId())

                .process(new EventRouting.DeduplicateAndClassify(settings))

                .name("Deduplicate and classify lateness")

                .uid("deduplicate-classify");

        // ====================================================
        // AGREGACION STATEFUL
        // ====================================================

        SingleOutputStreamOperator<RowData> metrics = onTime

                .keyBy(new ParsedEvent.ByEventType())

                .window(
                        TumblingEventTimeWindows.of(
                                Duration.ofSeconds(settings.windowSeconds)
                        )
                )

                .allowedLateness(
                        Duration.ofSeconds(settings.allowedLatenessSeconds)
                )

                .sideOutputLateData(EventRouting.LATE_AT_WINDOW)

                .aggregate(
                        new MetricsAggregate(),
                        new WindowMetrics()
                )

                .returns(outputType())

                .name("Transaction metrics")

                .uid("transaction-metrics");

        // ====================================================
        // CUARENTENA: TARDIOS E INVALIDOS
        // ====================================================

        DataStream<RowData> lateRows = onTime

                .getSideOutput(EventRouting.LATE)

                .union(metrics.getSideOutput(EventRouting.LATE_AT_WINDOW))

                .map(new Quarantine.ToRow(
                        Quarantine.KIND_LATE,
                        EventRouting.REASON_WINDOW_CLOSED_AT_AGGREGATION
                ))

                .returns(Quarantine.typeInfo())

                .name("Late events")

                .uid("late-events-rows");

        DataStream<RowData> invalidRows = valid

                .getSideOutput(EventRouting.INVALID)

                .map(new Quarantine.ToRow(
                        Quarantine.KIND_INVALID,
                        "invalid"
                ))

                .returns(Quarantine.typeInfo())

                .name("Invalid events")

                .uid("invalid-events-rows");

        // ====================================================
        // ICEBERG SINKS
        // ====================================================

        int sinkParallelism = config.sinkParallelism;

        IcebergSink.forRowData(metrics)

                .tableLoader(TableLoader.fromCatalog(catalogLoader, metricsTable))

                .writeParallelism(sinkParallelism)

                .uidSuffix("transaction-metrics-sink")

                .append();

        IcebergSink.forRowData(lateRows)

                .tableLoader(TableLoader.fromCatalog(catalogLoader, lateTable))

                .writeParallelism(sinkParallelism)

                .uidSuffix("late-events-sink")

                .append();

        IcebergSink.forRowData(invalidRows)

                .tableLoader(TableLoader.fromCatalog(catalogLoader, invalidTable))

                .writeParallelism(sinkParallelism)

                .uidSuffix("invalid-events-sink")

                .append();

        // ====================================================
        // EJECUTAR PIPELINE
        // ====================================================

        env.execute(config.jobName);
    }
}