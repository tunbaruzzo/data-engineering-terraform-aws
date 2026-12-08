package com.dataengineering;

// ============================================================
// DATA ENGINEERING - CAPSTONE REALTIME
// KINESIS -> FLINK -> ICEBERG
// JDBC CATALOG + POSTGRESQL + LOCALSTACK
// Base: Pre-entrega 05. Capstone 1.6: parser tolerante, watermarks por
// shard, deduplicacion con TTL, tardios e invalidos en cuarentena Iceberg.
// ============================================================

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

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

    // ========================================================
    // CONFIGURACION GENERAL
    // ========================================================

    private static final String REGION = requiredEnv("AWS_REGION");

    private static final String ENDPOINT =
            requiredLocalEndpoint();

    private static final String WAREHOUSE =
            requiredEnv("FLINK_WAREHOUSE_URI");

    private static final String CATALOG_NAME =
            requiredEnv("FLINK_CATALOG_NAME");

    private static final String DATABASE =
            requiredEnv("FLINK_ICEBERG_DATABASE");

    private static final String TABLE =
            requiredEnv("FLINK_ICEBERG_TABLE");

    private static final Logger LOG = LoggerFactory.getLogger(LakehouseJob.class);

    // ========================================================
    // CONFIGURACION DE CREDENCIALES
    // ========================================================

    private static String requiredEnv(String name) {

        String value = System.getenv(name);

        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                    "Variable de entorno requerida: " + name
            );
        }

        return value;
    }

    // ========================================================
    // CATALOGO JDBC DE ICEBERG
    // ========================================================

    // El job JDBC local no debe conectarse a AWS real.
    private static String requiredLocalEndpoint() {
        String endpoint = requiredEnv("FLINK_LOCALSTACK_ENDPOINT");
        if (!"http://localstack:4566".equals(endpoint)) {
            throw new IllegalStateException("Endpoint LocalStack interno no autorizado");
        }
        return endpoint;
    }

    private static int positiveIntEnv(String name) {
        int value = Integer.parseInt(requiredEnv(name));
        if (value < 1) {
            throw new IllegalArgumentException("Valor positivo requerido: " + name);
        }
        return value;
    }

    private static CatalogLoader createCatalogLoader() {

        Map<String, String> properties = new HashMap<>();

        properties.put(
                "uri",
                requiredEnv("FLINK_CATALOG_JDBC_URL")
        );

        properties.put(
                "jdbc.user",
                requiredEnv("POSTGRES_USER")
        );

        properties.put(
                "jdbc.password",
                requiredEnv("POSTGRES_PASSWORD")
        );

        properties.put("warehouse", WAREHOUSE);

        properties.put(
                "io-impl",
                "org.apache.iceberg.aws.s3.S3FileIO"
        );

        properties.put("s3.endpoint", ENDPOINT);

        properties.put("s3.path-style-access", "true");

        properties.put("client.region", REGION);

        // Credenciales ficticias exclusivas de LocalStack.
        properties.put("s3.access-key-id", "test");
        properties.put("s3.secret-access-key", "test");

        return CatalogLoader.custom(
                CATALOG_NAME,
                properties,
                new org.apache.hadoop.conf.Configuration(false),
                "org.apache.iceberg.jdbc.JdbcCatalog"
        );
    }

    // ========================================================
    // DEFINICION DE LA TABLA ICEBERG
    // ========================================================

    private static void createIcebergTable(
            CatalogLoader catalogLoader,
            TableIdentifier identifier,
            Schema schema,
            PartitionSpec partitionSpec) {

        Catalog catalog = catalogLoader.loadCatalog();

        SupportsNamespaces namespaces =
                (SupportsNamespaces) catalog;

        Namespace namespace = Namespace.of(DATABASE);

        // Crear el namespace si todavia no existe.
        if (!namespaces.namespaceExists(namespace)) {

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

        catalog.createTable(
                identifier,
                schema,
                partitionSpec,
                tableProperties
        );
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

        // Inicializar el driver JDBC.
        Class.forName("org.postgresql.Driver");

        if (args.length != 1) {

            throw new IllegalArgumentException(
                    "Se requiere el ARN del stream Kinesis local"
            );
        }

        String streamArn = args[0];

        // Parametros temporales y de cuarentena (valores acordados por
        // defecto; sobrescribibles por variables FLINK_* opcionales).
        JobSettings settings = JobSettings.fromEnvironment();

        if (settings.lateTable.equals(TABLE)
                || settings.invalidTable.equals(TABLE)) {

            throw new IllegalArgumentException(
                    "Las tablas de cuarentena deben ser distintas de la tabla de metricas"
            );
        }

        LOG.info("Configuracion efectiva del job: {}", settings);

        // ====================================================
        // ENTORNO DE EJECUCION Y CHECKPOINTING
        // ====================================================

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment
                        .getExecutionEnvironment();

        env.setParallelism(positiveIntEnv("FLINK_PARALLELISM"));

        // Iceberg confirma los archivos mediante checkpoints.
        env.enableCheckpointing(
                settings.checkpointIntervalSeconds * 1000L,
                CheckpointingMode.EXACTLY_ONCE
        );

        env.getCheckpointConfig()
                .setCheckpointTimeout(120000L);

        env.getCheckpointConfig()
                .setMaxConcurrentCheckpoints(1);

        // ====================================================
        // INICIALIZAR CATALOGO Y TABLAS
        // ====================================================

        CatalogLoader catalogLoader =
                createCatalogLoader();

        TableIdentifier metricsTable =
                TableIdentifier.of(DATABASE, TABLE);

        TableIdentifier lateTable =
                TableIdentifier.of(DATABASE, settings.lateTable);

        TableIdentifier invalidTable =
                TableIdentifier.of(DATABASE, settings.invalidTable);

        Schema metricsSchema = metricsSchema();

        createIcebergTable(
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
                    catalogLoader,
                    quarantineTable,
                    quarantineSchema,
                    Quarantine.partitionSpec(quarantineSchema)
            );
        }

        // ====================================================
        // FUENTE KINESIS - LOCALSTACK
        // ====================================================

        Configuration sourceConfig =
                new Configuration();

        sourceConfig.setString("aws.region", REGION);

        sourceConfig.setString("aws.endpoint", ENDPOINT);

        sourceConfig.setString(
                "aws.credentials.provider",
                "ENV_VAR"
        );

        sourceConfig.set(
                KinesisSourceConfigOptions.STREAM_INITIAL_POSITION,
                KinesisSourceConfigOptions.InitialPosition.TRIM_HORIZON
        );

        // Parser tolerante en la fuente: un registro invalido no lanza
        // excepciones y no detiene el job.
        KinesisStreamsSource<ParsedEvent> source =
                KinesisStreamsSource.<ParsedEvent>builder()
                        .setStreamArn(streamArn)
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
                        "Kinesis LocalStack",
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

        int sinkParallelism = positiveIntEnv("FLINK_SINK_PARALLELISM");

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

        env.execute(
                "Capstone - Local Iceberg Lakehouse"
        );
    }
}